import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.net.Socket;
import java.util.Scanner;


public class Client_3 {
    public static void main(String[] args) {
        String serverName = "127.0.0.1";
        int serverPort = 12000;
        String fileName;

        if (args.length >= 1) {
            fileName = args[0];
        } else {
            Scanner scanner = new Scanner(System.in);
            System.out.print("Enter the file name to download (with extension): ");
            fileName = scanner.nextLine().trim();
        }
        if (args.length >= 2) {
            serverName = args[1];
        }
        if (args.length >= 3) {
            serverPort = Integer.parseInt(args[2]);
        }

        try (
            Socket clientSocket = new Socket(serverName, serverPort);
            DataInputStream input =
                new DataInputStream(clientSocket.getInputStream());
            DataOutputStream output =
                new DataOutputStream(clientSocket.getOutputStream())
        ) {
            // 1. Client initiates communication.
            output.writeUTF("rdy");
            output.flush();

            String reply = input.readUTF();
            if (!reply.equals("rdy")) {
                System.out.println("Server did not accept communication.");
                return;
            }
            System.out.println("Server accepted communication.");

            // 2. Request the file name to download.
            output.writeUTF(fileName);
            output.flush();

            // 3. Server sends the file name back.
            String serverFileName = input.readUTF();
            System.out.println("Server is sending file: " + serverFileName);

            // 4. Ask how many chunks there are.
            output.writeUTF("# of chunks");
            output.flush();

            int numberOfChunks = input.readInt();
            System.out.println("Number of chunks: " + numberOfChunks);

            byte[][] chunks = new byte[numberOfChunks][];
            boolean[] received = new boolean[numberOfChunks];
            int receivedCount = 0;

            // 5. Tell the server we are ready to download.
            output.writeUTF("rdyD");
            output.flush();

            // 6. Receive the chunks (they arrive in random order).
            while (receivedCount < numberOfChunks) {
                int chunkIndex = input.readInt();
                int chunkSize = input.readInt();

                byte[] chunk = new byte[chunkSize];
                input.readFully(chunk);

                if (chunkIndex < 0 || chunkIndex >= numberOfChunks) {
                    System.out.println("Invalid chunk index: " + chunkIndex);
                    return;
                }

                if (!received[chunkIndex]) {
                    chunks[chunkIndex] = chunk;
                    received[chunkIndex] = true;
                    receivedCount++;
                }

                System.out.println(
                    "Received chunk " + chunkIndex +
                    " (" + chunkSize + " bytes)  [" +
                    receivedCount + "/" + numberOfChunks + "]"
                );

                // Request the next chunk until all chunks have arrived.
                if (receivedCount < numberOfChunks) {
                    output.writeUTF("next");
                    output.flush();
                }
            }

            // 7. Combine the chunks in index order and save to disk.
            //    The prefix keeps us from overwriting the original file
            //    when client and server run in the same folder.
            String savedName =
                "downloaded_" + new File(serverFileName).getName();

            long totalBytes = 0;
            try (FileOutputStream fileOutput = new FileOutputStream(savedName)) {
                for (int i = 0; i < numberOfChunks; i++) {
                    fileOutput.write(chunks[i]);
                    totalBytes += chunks[i].length;
                }
            }

            System.out.println(
                "All chunks received. Saved " + totalBytes +
                " bytes to " + savedName
            );

            // 8. Close the connection after sending "close".
            output.writeUTF("close");
            output.flush();
            System.out.println("Connection closed.");

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
