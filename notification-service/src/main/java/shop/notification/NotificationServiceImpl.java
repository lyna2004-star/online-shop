
package shop.notification;

import io.grpc.stub.StreamObserver;

public class NotificationServiceImpl
        extends NotificationServiceGrpc.NotificationServiceImplBase {

    @Override
    public void sendNotification(
            NotificationRequest request,
            StreamObserver<NotificationResponse> responseObserver) {

        System.out.println(
            "Notification for user " + request.getUserId()
            + " [" + request.getType() + "]: "
            + request.getMessage()
        );

        NotificationResponse response =
            NotificationResponse.newBuilder()
                .setSuccess(true)
                .setMessage("Notification received")
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
