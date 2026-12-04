import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.InputStreamReader;
import java.net.Socket;
import java.util.HashMap;
import java.util.Map;

public class Client {
    public static void main(String[] args) {
        String serverName = "127.0.0.1";
        int serverPort = 12000;

        try (
            Socket clientSocket = new Socket(serverName, serverPort);
            DataInputStream input =
                new DataInputStream(clientSocket.getInputStream());
            DataOutputStream output =
                new DataOutputStream(clientSocket.getOutputStream());
            BufferedReader userInput =
                new BufferedReader(new InputStreamReader(System.in))
        ) {
            // 1. Client initiates communication.
            output.writeUTF("rdy");
            output.flush();

            String readyMessage = input.readUTF();
            if (!readyMessage.equals("rdy")) {
                return;
            }
            System.out.println("Connected to server");

            // 2. Request the file name to download (with extension).
            System.out.print(
                "Enter the file name to download (with extension): "
            );
            String requestedName = userInput.readLine();
            if (requestedName == null) {
                requestedName = "";
            }
            requestedName = requestedName.trim();

            output.writeUTF(requestedName);
            output.flush();

            // 3. Receive the file name from the server.
            String fileName = input.readUTF();
            if (fileName.startsWith("ERROR")) {
                System.out.println("From Server: " + fileName);
                return;
            }

            // 4. Ask how many chunks there are.
            output.writeUTF("# of chunks");
            output.flush();

            int numberOfChunks = input.readInt();
            System.out.println(
                "Downloading " + fileName +
                " in " + numberOfChunks + " chunks"
            );

            // 5. Tell the server we are ready to download.
            output.writeUTF("rdyD");
            output.flush();

            Map<Integer, byte[]> chunks = new HashMap<>();

            // 6. Receive chunks in random order.
            while (chunks.size() < numberOfChunks) {
                int chunkIndex = input.readInt();
                int chunkSize = input.readInt();
                byte[] chunk = new byte[chunkSize];
                input.readFully(chunk);

                chunks.put(chunkIndex, chunk);
                System.out.println(
                    "Received chunk " + chunkIndex +
                    " (" + chunkSize + " bytes) [" +
                    chunks.size() + "/" + numberOfChunks + "]"
                );

                if (chunks.size() < numberOfChunks) {
                    output.writeUTF("next");
                    output.flush();
                }
            }

            int totalSize = 0;
            for (int i = 0; i < numberOfChunks; i++) {
                totalSize += chunks.get(i).length;
            }

            byte[] fileData = new byte[totalSize];
            int offset = 0;
            for (int i = 0; i < numberOfChunks; i++) {
                byte[] chunk = chunks.get(i);
                System.arraycopy(chunk, 0, fileData, offset, chunk.length);
                offset += chunk.length;
            }

            File downloadDir = new File("downloads");
            downloadDir.mkdirs();
            File savedFile = new File(downloadDir, new File(fileName).getName());

            try (FileOutputStream fileOutput = new FileOutputStream(savedFile)) {
                fileOutput.write(fileData);
            }

            System.out.println(
                "All chunks received. Saved " + fileData.length +
                " bytes to " + savedFile.getAbsolutePath()
            );

            // 7. Close the connection after sending "close".
            output.writeUTF("close");
            output.flush();

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
