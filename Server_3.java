import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class Server_3 {
    public static void main(String[] args) {
        int serverPort = 12000;

        try (ServerSocket serverSocket = new ServerSocket(serverPort)) {
            System.out.println("The server is ready to receive");

            try (
                Socket connectionSocket = serverSocket.accept();
                DataInputStream input =
                    new DataInputStream(connectionSocket.getInputStream());
                DataOutputStream output =
                    new DataOutputStream(connectionSocket.getOutputStream())
            ) {
                // 1. Wait for the client to initiate communication.
                String readyMessage = input.readUTF();

                if (!readyMessage.equals("rdy")) {
                    return;
                }

                output.writeUTF("rdy");
                output.flush();

                // 2. Receive the requested file name.
                String fileName = input.readUTF();
                File file = new File(fileName);

                // 3. Send the file name back to the client.
                output.writeUTF(fileName);
                output.flush();

                // Read the file into memory so it can be split into chunks.
                byte[] fileData;

                try (FileInputStream fileInput = new FileInputStream(file)) {
                    fileData = fileInput.readAllBytes();
                }

                // Stage 3 requires at least 100 chunks.
                int numberOfChunks = 100;
                byte[][] chunks = new byte[numberOfChunks][];

                // Split the file into 100 indexed chunks.
                for (int i = 0; i < numberOfChunks; i++) {
                    int start =
                        (int) ((long) i * fileData.length / numberOfChunks);
                    int end =
                        (int) ((long) (i + 1) * fileData.length / numberOfChunks);

                    int chunkSize = end - start;

                    chunks[i] = new byte[chunkSize];

                    System.arraycopy(
                        fileData,
                        start,
                        chunks[i],
                        0,
                        chunkSize
                    );
                }

                // 4. Client asks how many chunks there are.
                String chunkRequest = input.readUTF();

                if (!chunkRequest.equals("# of chunks")) {
                    return;
                }

                output.writeInt(numberOfChunks);
                output.flush();

                // 5. Wait until the client is ready to download.
                String downloadReady = input.readUTF();

                if (!downloadReady.equals("rdyD")) {
                    return;
                }

                // Create a random order containing every chunk exactly once.
                List<Integer> randomOrder = new ArrayList<>();

                for (int i = 0; i < numberOfChunks; i++) {
                    randomOrder.add(i);
                }

                Collections.shuffle(randomOrder);

                // 6. Send the chunks in random order.
                for (int sentChunks = 0;
                     sentChunks < numberOfChunks;
                     sentChunks++) {

                    int chunkIndex = randomOrder.get(sentChunks);
                    byte[] chunk = chunks[chunkIndex];

                    output.writeInt(chunkIndex);
                    output.writeInt(chunk.length);
                    output.write(chunk);
                    output.flush();

                    System.out.println(
                        "Sent chunk " + chunkIndex +
                        " (" + chunk.length + " bytes)"
                    );

                    // Wait for the client to request the next chunk.
                    if (sentChunks < numberOfChunks - 1) {
                        String nextMessage = input.readUTF();

                        if (!nextMessage.equals("next")) {
                            return;
                        }
                    }
                }

                // 7. Wait for the client to close the connection.
                String closeMessage = input.readUTF();

                if (closeMessage.equals("close")) {
                    System.out.println(
                        "All chunks sent. Closing connection."
                    );
                }
            }

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
