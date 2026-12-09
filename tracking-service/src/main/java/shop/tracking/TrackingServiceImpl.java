package shop.tracking;

import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

// Simulated delivery tracking. The state lives in memory, one session per open stream.
public class TrackingServiceImpl extends TrackingServiceGrpc.TrackingServiceImplBase {

    private static final String[] STEPS =
            {"PREPARING", "SHIPPED", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED"};
    private static final String[] PLACES =
            {"Warehouse", "Sorting center", "On the road", "Near the address", "Customer"};

    private final long stepMs =
            Long.parseLong(System.getenv().getOrDefault("STEP_DELAY_MS", "3000"));

    // daemon threads: they must not keep the JVM alive at shutdown
    private final ScheduledExecutorService scheduler =
            Executors.newScheduledThreadPool(2, r -> {
                Thread t = new Thread(r);
                t.setDaemon(true);
                return t;
            });

    @Override
    public StreamObserver<TrackingCommand> track(StreamObserver<TrackingEvent> responseObserver) {
        return new Session((ServerCallStreamObserver<TrackingEvent>) responseObserver);
    }

    private class Session implements StreamObserver<TrackingCommand> {

        private final ServerCallStreamObserver<TrackingEvent> out;
        private String orderId = "";
        private int step = -1;            // -1 = not started
        private boolean paused;
        private boolean closed;
        private ScheduledFuture<?> task;

        Session(ServerCallStreamObserver<TrackingEvent> out) {
            this.out = out;
            out.setOnCancelHandler(this::stop);   // the client disappeared: stop working
        }

        @Override
        public synchronized void onNext(TrackingCommand cmd) {
            if (closed) {
                return;
            }
            switch (cmd.getAction().trim().toUpperCase()) {
                case "START" -> start(cmd.getOrderId().trim());
                case "PAUSE" -> {
                    if (task == null) {
                        send("Nothing to pause: send START first");
                    } else {
                        paused = true;
                        send("Tracking paused");
                    }
                }
                case "RESUME" -> {
                    if (task == null) {
                        send("Nothing to resume: send START first");
                    } else {
                        paused = false;
                        send("Tracking resumed");
                    }
                }
                case "STATUS" -> send("Current status");
                case "STOP" -> finish("Tracking stopped by the client");
                default -> send("Unknown command '" + cmd.getAction()
                        + "' (START, PAUSE, RESUME, STATUS, STOP)");
            }
        }

        @Override
        public synchronized void onError(Throwable t) {
            stop();
        }

        @Override
        public synchronized void onCompleted() {
            if (!closed) {
                finish(null);
            }
        }

        private void start(String id) {
            if (id.isEmpty()) {
                send("order_id is required");
                return;
            }
            if (task != null) {
                send("Already tracking " + orderId);
                return;
            }
            orderId = id;
            step = 0;
            send("Tracking started");
            task = scheduler.scheduleWithFixedDelay(this::tick, stepMs, stepMs, TimeUnit.MILLISECONDS);
        }

        // Called regularly by the scheduler: moves the delivery to the next state
        private synchronized void tick() {
            if (closed || paused) {
                return;
            }
            if (step < STEPS.length - 1) {
                step++;
                send(step == STEPS.length - 1 ? "Delivered" : "Status changed");
            }
            if (step == STEPS.length - 1) {
                finish(null);
            }
        }

        private void send(String message) {
            if (closed) {
                return;
            }
            if (out.isCancelled()) {
                stop();
                return;
            }
            boolean started = step >= 0;
            try {
                out.onNext(TrackingEvent.newBuilder()
                        .setOrderId(orderId)
                        .setStatus(started ? STEPS[step] : "NOT_STARTED")
                        .setLocation(started ? PLACES[step] : "-")
                        .setProgress(started ? step * 100 / (STEPS.length - 1) : 0)
                        .setMessage(message)
                        .setTimestampMs(System.currentTimeMillis())
                        .build());
            } catch (RuntimeException e) {
                stop();
            }
        }

        private void finish(String lastMessage) {
            if (lastMessage != null) {
                send(lastMessage);
            }
            if (closed) {
                return;
            }
            stop();
            try {
                out.onCompleted();
            } catch (RuntimeException ignored) {
                // the client already left
            }
        }

        private synchronized void stop() {
            closed = true;
            if (task != null) {
                task.cancel(false);
            }
        }
    }
}