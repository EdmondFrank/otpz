//! Embedded observer: a small HTTP server exposing node introspection as a
//! JSON API and a built-in single-page UI. Modelled on the Ergo observer
//! application: read plane (`/api/...`), optional manage plane, default
//! loopback listener, zero external dependencies.
const std = @import("std");
const net = std.Io.net;
const http = std.http;
const types = @import("types.zig");
const runtime = @import("runtime.zig");
const inspect = @import("inspect.zig");
const application = @import("application.zig");
const log_mod = @import("log.zig");

const Allocator = std.mem.Allocator;
const Node = runtime.Node;
const Pid = types.Pid;

pub const version = "0.1.0";

const ui_html = @embedFile("observer_ui.html");

pub const Options = struct {
    /// Listen address, "host:port". Defaults to loopback for development.
    listen: []const u8 = "127.0.0.1:9911",
    /// Refuse every mutating endpoint.
    read_only: bool = false,
    /// Default number of log entries returned by `/api/logs`.
    log_limit: usize = 500,
    /// Log ring buffer capacity retained on the node while the observer runs.
    log_ring: u32 = 1024,
    /// Upper bound for process list / tree scans.
    max_process_limit: u32 = 5000,
};

pub const Server = struct {
    node: *Node,
    alloc: Allocator,
    io: std.Io,
    options: Options,
    listener: net.Server,
    accept_thread: ?std.Thread = null,
    running: std.atomic.Value(bool) = .init(false),
    mu: std.Io.Mutex = .init,
    conn_cond: std.Io.Condition = .init,
    active_conns: u32 = 0,
    requests: std.atomic.Value(u64) = .init(0),
    refusals: std.atomic.Value(u64) = .init(0),

    /// Start the observer on `node`. Returns the server handle; call `deinit`
    /// to stop accepting and release the listener.
    pub fn start(node: *Node, options: Options) !*Server {
        const alloc = node.alloc;
        const addr = try net.IpAddress.parseLiteral(options.listen);
        var listener = try addr.listen(node.io, .{ .reuse_address = true });
        const self = try alloc.create(Server);
        errdefer alloc.destroy(self);
        self.* = .{
            .node = node,
            .alloc = alloc,
            .io = node.io,
            .options = options,
            .listener = listener,
        };
        node.log.enableRing(options.log_ring);
        self.running.store(true, .release);
        self.accept_thread = std.Thread.spawn(
            .{ .allocator = alloc, .stack_size = runtime.thread_stack_bytes },
            acceptLoop,
            .{self},
        ) catch |err| {
            listener.deinit(node.io);
            return err;
        };
        node.log.info("observer listening on http://{s}", .{options.listen});
        return self;
    }

    pub fn deinit(self: *Server) void {
        const io = self.io;
        self.running.store(false, .release);
        // Closing a listener is not enough to unblock accept on Linux; wake it
        // with a throwaway connection (same trick as dist.Manager).
        var wake: ?net.Stream = null;
        const addr = wakeAddress(self.listener.socket.address);
        wake = addr.connect(io, .{ .mode = .stream }) catch null;
        if (self.accept_thread) |t| {
            t.join();
            self.accept_thread = null;
        }
        if (wake) |s| s.close(io);
        self.listener.deinit(io);

        self.mu.lockUncancelable(io);
        while (self.active_conns > 0) self.conn_cond.waitUncancelable(io, &self.mu);
        self.mu.unlock(io);
        self.node.log.disableRing();
        self.alloc.destroy(self);
    }
};

fn wakeAddress(addr: net.IpAddress) net.IpAddress {
    return switch (addr) {
        .ip4 => |a| if (std.mem.allEqual(u8, &a.bytes, 0))
            .{ .ip4 = net.Ip4Address.loopback(a.port) }
        else
            addr,
        .ip6 => |a| if (std.mem.allEqual(u8, &a.bytes, 0))
            .{ .ip6 = net.Ip6Address.loopback(a.port) }
        else
            addr,
    };
}

const ConnCtx = struct { server: *Server, stream: net.Stream };

fn acceptLoop(self: *Server) void {
    const io = self.io;
    while (self.running.load(.acquire)) {
        const stream = self.listener.accept(io) catch {
            if (!self.running.load(.acquire)) break;
            std.Io.sleep(io, .fromMilliseconds(5), .awake) catch {};
            continue;
        };
        if (!self.running.load(.acquire)) {
            stream.close(io);
            break;
        }
        const cc = self.alloc.create(ConnCtx) catch {
            stream.close(io);
            continue;
        };
        cc.* = .{ .server = self, .stream = stream };
        self.mu.lockUncancelable(io);
        self.active_conns += 1;
        self.mu.unlock(io);
        const t = std.Thread.spawn(
            .{ .allocator = self.alloc, .stack_size = runtime.thread_stack_bytes },
            connThread,
            .{cc},
        ) catch {
            self.mu.lockUncancelable(io);
            self.active_conns -= 1;
            self.conn_cond.signal(io);
            self.mu.unlock(io);
            stream.close(io);
            self.alloc.destroy(cc);
            continue;
        };
        t.detach();
    }
}

fn connThread(cc: *ConnCtx) void {
    const self = cc.server;
    const stream = cc.stream;
    self.alloc.destroy(cc);
    const io = self.io;
    defer {
        self.mu.lockUncancelable(io);
        self.active_conns -= 1;
        self.conn_cond.signal(io);
        self.mu.unlock(io);
    }
    defer stream.close(io);

    const rbuf = self.alloc.alloc(u8, 16 * 1024) catch return;
    defer self.alloc.free(rbuf);
    const wbuf = self.alloc.alloc(u8, 8 * 1024) catch return;
    defer self.alloc.free(wbuf);

    var reader = net.Stream.Reader.init(stream, io, rbuf);
    var writer = net.Stream.Writer.init(stream, io, wbuf);
    var server = http.Server.init(&reader.interface, &writer.interface);
    var req = server.receiveHead() catch return;
    _ = self.requests.fetchAdd(1, .monotonic);
    handleRequest(self, &req) catch {};
}

// ---------------------------------------------------------------------------
// Routing
// ---------------------------------------------------------------------------

const Param = struct { key: []const u8, value: []const u8 };

fn decodeComponent(alloc: Allocator, text: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(alloc);
    var i: usize = 0;
    while (i < text.len) : (i += 1) {
        const ch = text[i];
        if (ch == '+') {
            try out.append(alloc, ' ');
        } else if (ch == '%' and i + 2 < text.len) {
            const hi = std.fmt.charToDigit(text[i + 1], 16) catch {
                try out.append(alloc, ch);
                continue;
            };
            const lo = std.fmt.charToDigit(text[i + 2], 16) catch {
                try out.append(alloc, ch);
                continue;
            };
            try out.append(alloc, hi * 16 + lo);
            i += 2;
        } else {
            try out.append(alloc, ch);
        }
    }
    return out.toOwnedSlice(alloc);
}

fn parseQuery(alloc: Allocator, query: []const u8) ![]Param {
    var out: std.ArrayList(Param) = .empty;
    errdefer out.deinit(alloc);
    var it = std.mem.splitScalar(u8, query, '&');
    while (it.next()) |pair| {
        if (pair.len == 0) continue;
        const eq = std.mem.findScalar(u8, pair, '=');
        const raw_key = if (eq) |i| pair[0..i] else pair;
        const raw_val = if (eq) |i| pair[i + 1 ..] else "";
        try out.append(alloc, .{
            .key = try decodeComponent(alloc, raw_key),
            .value = try decodeComponent(alloc, raw_val),
        });
    }
    return out.toOwnedSlice(alloc);
}

fn getParam(params: []const Param, key: []const u8) ?[]const u8 {
    for (params) |p| {
        if (std.mem.eql(u8, p.key, key)) return p.value;
    }
    return null;
}

fn getU64(params: []const Param, key: []const u8) ?u64 {
    const v = getParam(params, key) orelse return null;
    if (v.len == 0) return null;
    return std.fmt.parseInt(u64, v, 10) catch null;
}

fn getU32(params: []const Param, key: []const u8) ?u32 {
    const v = getParam(params, key) orelse return null;
    if (v.len == 0) return null;
    return std.fmt.parseInt(u32, v, 10) catch null;
}

fn parsePid(node: *Node, text: []const u8) ?Pid {
    const t = std.mem.trim(u8, text, " \t\r\n");
    if (t.len == 0) return null;
    if (t[0] == '<') {
        const inner = if (t[t.len - 1] == '>') t[1 .. t.len - 1] else t[1..];
        var it = std.mem.splitScalar(u8, inner, '.');
        _ = it.next() orelse return null; // leading 0
        const node_text = it.next() orelse return null;
        const id_text = it.next() orelse return null;
        const nid = std.fmt.parseInt(u32, node_text, 10) catch return null;
        const id = std.fmt.parseInt(u64, id_text, 10) catch return null;
        return .{ .node = nid, .id = id };
    }
    const id = std.fmt.parseInt(u64, t, 10) catch return null;
    return .{ .node = node.id, .id = id };
}

fn respond(req: *http.Server.Request, status: http.Status, content_type: []const u8, body: []const u8) !void {
    const headers = [_]http.Header{
        .{ .name = "content-type", .value = content_type },
        .{ .name = "cache-control", .value = "no-store" },
    };
    try req.respond(body, .{ .status = status, .keep_alive = false, .extra_headers = &headers });
}

const ErrorBody = struct { @"error": []const u8 };

fn respondError(req: *http.Server.Request, alloc: Allocator, status: http.Status, message: []const u8) !void {
    try respondJson(req, alloc, ErrorBody{ .@"error" = message }, status);
}

fn respondJson(req: *http.Server.Request, alloc: Allocator, value: anytype, status: http.Status) !void {
    var aw = std.Io.Writer.Allocating.init(alloc);
    defer aw.deinit();
    try std.json.Stringify.value(value, .{}, &aw.writer);
    try respond(req, status, "application/json", aw.written());
}

const capabilities_list = [_][]const u8{
    "inspect.node",         "inspect.overview", "inspect.registry",
    "inspect.process_list", "inspect.process",  "inspect.applications",
    "inspect.tree",         "inspect.events",   "inspect.network",
    "inspect.modules",      "inspect.metrics",  "inspect.logs",
    "manage.kill",          "manage.exit",      "manage.log_level",
    "manage.app_stop",
};

const Capabilities = struct {
    version: []const u8,
    schema_version: u32,
    read_only: bool,
    surfaces: []const []const u8,
    capabilities: []const []const u8,
};

const OverviewBody = struct {
    schema_version: u32,
    node: inspect.NodeInfo,
    top_reductions: inspect.ProcessList,
    top_memory: inspect.ProcessList,
    top_mailbox: inspect.ProcessList,
};

fn handleRequest(self: *Server, req: *http.Server.Request) !void {
    const target = req.head.target;
    const qi = std.mem.findScalar(u8, target, '?');
    const path = if (qi) |i| target[0..i] else target;
    const query = if (qi) |i| target[i + 1 ..] else "";
    const method = req.head.method;

    var arena_state = std.heap.ArenaAllocator.init(self.alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    if (method == .GET and std.mem.eql(u8, path, "/")) {
        return respond(req, .ok, "text/html; charset=utf-8", ui_html);
    }
    if (!std.mem.startsWith(u8, path, "/api/") and !std.mem.eql(u8, path, "/metrics")) {
        return respondError(req, arena, .not_found, "not found");
    }

    const params = parseQuery(arena, query) catch |err| {
        return respondError(req, arena, .bad_request, @errorName(err));
    };

    if (std.mem.eql(u8, path, "/api/capabilities")) {
        if (method != .GET) return respondError(req, arena, .method_not_allowed, "use GET");
        const surfaces = [_][]const u8{ "api", "ui" };
        const caps: []const []const u8 = if (self.options.read_only) readOnlyCaps() else &capabilities_list;
        return respondJson(req, arena, Capabilities{
            .version = version,
            .schema_version = inspect.schema_version,
            .read_only = self.options.read_only,
            .surfaces = &surfaces,
            .capabilities = caps,
        }, .ok);
    }

    // Reads
    if (method == .GET) {
        if (std.mem.eql(u8, path, "/api/node")) {
            const info = try inspect.nodeInfo(self.node, arena);
            return respondJson(req, arena, info, .ok);
        }
        if (std.mem.eql(u8, path, "/api/overview")) {
            const info = try inspect.nodeInfo(self.node, arena);
            const top_reductions = try inspect.processList(self.node, arena, .{ .sort = .reductions, .order = .desc, .limit = 10 });
            const top_memory = try inspect.processList(self.node, arena, .{ .sort = .memory, .order = .desc, .limit = 10 });
            const top_mailbox = try inspect.processList(self.node, arena, .{ .sort = .mailbox, .order = .desc, .limit = 10 });
            return respondJson(req, arena, OverviewBody{
                .schema_version = inspect.schema_version,
                .node = info,
                .top_reductions = top_reductions,
                .top_memory = top_memory,
                .top_mailbox = top_mailbox,
            }, .ok);
        }
        if (std.mem.eql(u8, path, "/api/registry")) {
            const reg = try inspect.registry(self.node, arena);
            return respondJson(req, arena, reg, .ok);
        }
        if (std.mem.eql(u8, path, "/api/processes")) {
            const limit = getU32(params, "limit") orelse 500;
            const sort = if (getParam(params, "sort")) |s|
                (inspect.ProcessSort.parse(s) orelse return respondError(req, arena, .bad_request, "invalid sort"))
            else
                inspect.ProcessSort.pid;
            const order = if (getParam(params, "order")) |s|
                (inspect.SortOrder.parse(s) orelse return respondError(req, arena, .bad_request, "invalid order"))
            else
                inspect.SortOrder.asc;
            const filter = inspect.Filter{
                .name = getParam(params, "name"),
                .behavior = getParam(params, "behavior"),
                .state = getParam(params, "state"),
                .min_mailbox = getU32(params, "min_mailbox") orelse 0,
                .min_reductions = getU64(params, "min_reductions") orelse 0,
                .min_memory = getU64(params, "min_memory") orelse 0,
                .start_id = getU64(params, "start") orelse 0,
                .sort = sort,
                .order = order,
                .offset = getU32(params, "offset") orelse 0,
                .limit = @min(limit, self.options.max_process_limit),
            };
            const list = try inspect.processList(self.node, arena, filter);
            return respondJson(req, arena, list, .ok);
        }
        if (std.mem.eql(u8, path, "/api/crashes")) {
            const dumps = @import("crash_dump.zig");
            const limit = std.fmt.parseInt(usize, getParam(params, "limit") orelse "16", 10) catch return respondError(req, arena, .bad_request, "invalid limit");
            if (limit > dumps.max_records) return respondError(req, arena, .bad_request, "invalid limit");
            return respondJson(req, arena, try dumps.snapshot(self.node, limit, arena), .ok);
        }
        if (std.mem.eql(u8, path, "/api/trace")) {
            const trace_api = @import("sys.zig");
            const pid = parsePid(self.node, getParam(params, "pid") orelse "") orelse return respondError(req, arena, .bad_request, "invalid pid");
            const limit = std.fmt.parseInt(usize, getParam(params, "limit") orelse "64", 10) catch return respondError(req, arena, .bad_request, "invalid limit");
            const view = trace_api.traceSnapshot(self.node, pid, limit, arena) catch |err| switch (err) {
                error.NoProcess => return respondError(req, arena, .not_found, "process not found"),
                error.InvalidLimit => return respondError(req, arena, .bad_request, "invalid limit"),
                else => return err,
            };
            return respondJson(req, arena, view, .ok);
        }
        if (std.mem.eql(u8, path, "/api/process")) {
            const pid_text = getParam(params, "pid") orelse
                return respondError(req, arena, .bad_request, "missing pid");
            const pid = parsePid(self.node, pid_text) orelse
                return respondError(req, arena, .bad_request, "invalid pid");
            const info = try inspect.processInfo(self.node, arena, pid);
            if (info == null) return respondError(req, arena, .not_found, "process not found");
            return respondJson(req, arena, info.?, .ok);
        }
        if (std.mem.eql(u8, path, "/api/applications")) {
            const apps = try inspect.applications(self.node, arena);
            return respondJson(req, arena, apps, .ok);
        }
        if (std.mem.eql(u8, path, "/api/tree")) {
            const limit = @min(getU32(params, "limit") orelse 1000, self.options.max_process_limit);
            var root: ?Pid = null;
            if (getParam(params, "app")) |app_name| {
                const apps = try inspect.applications(self.node, arena);
                for (apps) |app| {
                    if (std.mem.eql(u8, app.name, app_name)) {
                        root = app.top;
                        break;
                    }
                }
            } else if (getParam(params, "pid")) |pid_text| {
                root = parsePid(self.node, pid_text);
            }
            const r = root orelse return respondError(req, arena, .not_found, "root not found");
            const t = try inspect.tree(self.node, arena, r, limit);
            return respondJson(req, arena, t, .ok);
        }
        if (std.mem.eql(u8, path, "/api/events")) {
            const list = try inspect.eventList(self.node, arena);
            return respondJson(req, arena, list, .ok);
        }
        if (std.mem.eql(u8, path, "/api/event")) {
            const name = getParam(params, "name") orelse
                return respondError(req, arena, .bad_request, "missing name");
            const info = try inspect.eventInfo(self.node, arena, name);
            if (info == null) return respondError(req, arena, .not_found, "event not found");
            return respondJson(req, arena, info.?, .ok);
        }
        if (std.mem.eql(u8, path, "/api/network")) {
            const info = try inspect.networkInfo(self.node, arena);
            return respondJson(req, arena, info, .ok);
        }
        if (std.mem.eql(u8, path, "/api/modules")) {
            const mods = try inspect.modules(self.node, arena);
            return respondJson(req, arena, mods, .ok);
        }
        if (std.mem.eql(u8, path, "/metrics")) {
            var aw = std.Io.Writer.Allocating.init(arena);
            defer aw.deinit();
            try inspect.prometheus(self.node, arena, &aw.writer);
            return respond(req, .ok, "text/plain; version=0.0.4; charset=utf-8", aw.written());
        }
        if (std.mem.eql(u8, path, "/api/metrics")) {
            const info = try inspect.metricsInfo(self.node, arena);
            return respondJson(req, arena, info, .ok);
        }
        if (std.mem.eql(u8, path, "/api/logs")) {
            var min_level: log_mod.Level = .debug;
            if (getParam(params, "level")) |lvl| {
                min_level = log_mod.Level.parse(lvl) orelse
                    return respondError(req, arena, .bad_request, "invalid level");
            }
            const limit: usize = @min(getU32(params, "limit") orelse self.options.log_limit, 2000);
            const entries = try inspect.logs(self.node, arena, min_level, limit);
            return respondJson(req, arena, entries, .ok);
        }
        return respondError(req, arena, .not_found, "unknown endpoint");
    }

    // Manage plane
    if (self.options.read_only) {
        _ = self.refusals.fetchAdd(1, .acq_rel);
        return respondError(req, arena, .forbidden, "read-only observer");
    }

    if (std.mem.eql(u8, path, "/api/process/kill")) {
        if (method != .POST) return respondError(req, arena, .method_not_allowed, "use POST");
        const pid_text = getParam(params, "pid") orelse
            return respondError(req, arena, .bad_request, "missing pid");
        const pid = parsePid(self.node, pid_text) orelse
            return respondError(req, arena, .bad_request, "invalid pid");
        if (!self.node.isAlive(pid)) return respondError(req, arena, .not_found, "process not found");
        inspect.killProcess(self.node, pid);
        return respondJson(req, arena, struct { ok: bool }{ .ok = true }, .ok);
    }
    if (std.mem.eql(u8, path, "/api/process/exit")) {
        if (method != .POST) return respondError(req, arena, .method_not_allowed, "use POST");
        const pid_text = getParam(params, "pid") orelse
            return respondError(req, arena, .bad_request, "missing pid");
        const pid = parsePid(self.node, pid_text) orelse
            return respondError(req, arena, .bad_request, "invalid pid");
        const kind_text = getParam(params, "reason") orelse "shutdown";
        const kind: types.ExitReason.Kind = if (std.mem.eql(u8, kind_text, "normal"))
            .normal
        else if (std.mem.eql(u8, kind_text, "shutdown"))
            .shutdown
        else if (std.mem.eql(u8, kind_text, "shutdown_reason"))
            .shutdown_reason
        else if (std.mem.eql(u8, kind_text, "crash"))
            .crash
        else if (std.mem.eql(u8, kind_text, "killed"))
            .killed
        else
            return respondError(req, arena, .bad_request, "invalid reason");
        const msg = getParam(params, "msg") orelse "";
        if (!self.node.isAlive(pid)) return respondError(req, arena, .not_found, "process not found");
        inspect.exitProcess(self.node, pid, kind, msg);
        return respondJson(req, arena, struct { ok: bool }{ .ok = true }, .ok);
    }
    if (std.mem.eql(u8, path, "/api/log-level")) {
        if (method != .PUT and method != .POST) return respondError(req, arena, .method_not_allowed, "use PUT");
        const level_text = getParam(params, "level") orelse
            return respondError(req, arena, .bad_request, "missing level");
        const level = log_mod.Level.parse(level_text) orelse
            return respondError(req, arena, .bad_request, "invalid level");
        self.node.log.setLevel(level);
        return respondJson(req, arena, struct { ok: bool, level: []const u8 }{ .ok = true, .level = level.label() }, .ok);
    }
    if (std.mem.eql(u8, path, "/api/applications/stop")) {
        if (method != .POST) return respondError(req, arena, .method_not_allowed, "use POST");
        const name = getParam(params, "name") orelse
            return respondError(req, arena, .bad_request, "missing name");
        application.stop(self.node, name, 5000) catch |err| {
            return respondError(req, arena, .bad_request, @errorName(err));
        };
        return respondJson(req, arena, struct { ok: bool }{ .ok = true }, .ok);
    }
    return respondError(req, arena, .not_found, "unknown endpoint");
}

fn readOnlyCaps() []const []const u8 {
    const reads = [_][]const u8{
        "inspect.node",         "inspect.overview", "inspect.registry",
        "inspect.process_list", "inspect.process",  "inspect.applications",
        "inspect.tree",         "inspect.events",   "inspect.network",
        "inspect.modules",      "inspect.metrics",  "inspect.logs",
    };
    return &reads;
}
