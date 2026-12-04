import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class Server {
    public static void main(String[] args) {
        int serverPort = 12000;

        try (ServerSocket serverSocket = new ServerSocket(serverPort)) {
            System.out.println("The server is ready to receive");

            while (true) {
                try (
                    Socket connectionSocket = serverSocket.accept();
                    DataInputStream input =
                        new DataInputStream(connectionSocket.getInputStream());
                    DataOutputStream output =
                        new DataOutputStream(connectionSocket.getOutputStream())
                ) {
                    System.out.println(
                        "Connected to " + connectionSocket.getRemoteSocketAddress()
                    );
                    handleClient(input, output);
                } catch (Exception e) {
                    e.printStackTrace();
                }

                System.out.println("Connection closed\n");
            }

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void handleClient(
        DataInputStream input,
        DataOutputStream output
    ) throws Exception {
        if (!input.readUTF().equals("rdy")) {
            return;
        }
        output.writeUTF("rdy");
        output.flush();

        String fileName = new File(input.readUTF()).getName();
        File file = new File(fileName);
        if (!file.isFile()) {
            System.out.println("Requested file not found: " + fileName);
            output.writeUTF("ERROR: file not found");
            output.flush();
            return;
        }
        output.writeUTF(fileName);
        output.flush();

        byte[] fileData;
        try (FileInputStream fileInput = new FileInputStream(file)) {
            fileData = fileInput.readAllBytes();
        }

        int numberOfChunks = 100;
        byte[][] chunks = splitIntoChunks(fileData, numberOfChunks);

        if (!input.readUTF().equals("# of chunks")) {
            return;
        }
        output.writeInt(numberOfChunks);
        output.flush();

        if (!input.readUTF().equals("rdyD")) {
            return;
        }

        List<Integer> randomOrder = new ArrayList<>();
        for (int i = 0; i < numberOfChunks; i++) {
            randomOrder.add(i);
        }
        Collections.shuffle(randomOrder);

        for (int sentChunks = 0; sentChunks < numberOfChunks; sentChunks++) {
            int chunkIndex = randomOrder.get(sentChunks);
            byte[] chunk = chunks[chunkIndex];

            output.writeInt(chunkIndex);
            output.writeInt(chunk.length);
            output.write(chunk);
            output.flush();
            System.out.println(
                "Sent chunk " + chunkIndex + " (" + chunk.length + " bytes)"
            );

            if (sentChunks < numberOfChunks - 1) {
                if (!input.readUTF().equals("next")) {
                    return;
                }
            }
        }

        if (input.readUTF().equals("close")) {
            System.out.println("All chunks sent. Closing connection.");
        }
    }

    // Spreads the bytes as evenly as possible; files smaller than numChunks
    // bytes produce some empty chunks so the count is always numChunks.
    private static byte[][] splitIntoChunks(byte[] data, int numChunks) {
        byte[][] chunks = new byte[numChunks][];
        int size = data.length;
        for (int i = 0; i < numChunks; i++) {
            int start = (int) ((long) i * size / numChunks);
            int end = (int) ((long) (i + 1) * size / numChunks);
            chunks[i] = new byte[end - start];
            System.arraycopy(data, start, chunks[i], 0, end - start);
        }
        return chunks;
    }
}
