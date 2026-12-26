//! A rejected shipment releases the payment and stock reservations.
const std = @import("std");
const otp = @import("otpz");

const Order = struct {
    stock: u32 = 1,
    paid: bool = false,
    shipped: bool = false,
    fn reserve(o: *Order) !void {
        if (o.stock == 0) return error.SoldOut;
        o.stock -= 1;
    }
    fn release(o: *Order) !void {
        o.stock += 1;
    }
    fn charge(o: *Order) !void {
        o.paid = true;
    }
    fn refund(o: *Order) !void {
        o.paid = false;
    }
    fn ship(_: *Order) !void {
        return error.NoCarrier;
    }
    fn cancel(o: *Order) !void {
        o.shipped = false;
    }
};

pub fn main() !void {
    const Checkout = otp.saga.Saga(Order);
    const steps = [_]Checkout.Step{
        .{ .name = "stock", .apply = Order.reserve, .compensate = Order.release },
        .{ .name = "payment", .apply = Order.charge, .compensate = Order.refund },
        .{ .name = "shipping", .apply = Order.ship, .compensate = Order.cancel },
    };
    var order = Order{};
    const report = try Checkout.run(&order, &steps);
    if (report.failure) |f| std.debug.print("{s}: {s}\n", .{ steps[f.index].name, @errorName(f.cause) });
    for (report.compensationFailures()) |f| std.debug.print("undo {s}: {s}\n", .{ steps[f.index].name, @errorName(f.cause) });
    std.debug.print("{s}: stock={d}, paid={}\n", .{ @tagName(report.status()), order.stock, order.paid });
    if (report.status() != .compensated or order.stock != 1 or order.paid) return error.UnexpectedOutcome;
}
