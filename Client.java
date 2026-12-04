
import java.io.*;
import java.net.*;
import java.util.Scanner;

public class Client {

    // Send a message to the server
    private static void send(DataOutputStream out, String message)
            throws IOException {
        out.writeUTF(message);
        out.flush();
    }

    // Receive a message from the server
    private static String receive(DataInputStream in)
            throws IOException {
        return in.readUTF();
    }

    public static void main(String[] args) throws IOException {

        String serverName = "10.203.21.201";
        int serverPort = 12000;

        try (Socket clientSocket = new Socket(serverName, serverPort);
             DataInputStream in = new DataInputStream(
                     clientSocket.getInputStream());
             DataOutputStream out = new DataOutputStream(
                     clientSocket.getOutputStream());
             Scanner scanner = new Scanner(System.in)) {

            // Initiate communication
            send(out, "rdy");

            String response = receive(in);

            if (response.equals("rdy")) {
                System.out.println("Server is ready");
            } else {
                throw new IOException("Server is not ready");
            }

            // Request file
            System.out.print("Enter file name: ");
            String fileName = scanner.nextLine();
            send(out, fileName);

            // Receive file name
            String serverFileName = receive(in);
            System.out.println("Downloading: " + serverFileName);

            // Request number of chunks
            send(out, "# of chunks");

            int numberOfChunks = Integer.parseInt(receive(in));

            System.out.println("Number of chunks: " + numberOfChunks);

            // Storage for chunks
            byte[][] chunks = new byte[numberOfChunks][];

            // Tell server client is ready to download
            send(out, "rdyD");

            for (int i = 0; i < numberOfChunks; i++) {

                // Receive chunk index
                int chunkIndex = Integer.parseInt(receive(in));

                // Receive chunk size
                int chunkSize = Integer.parseInt(receive(in));

                // Receive exactly chunkSize bytes
                byte[] chunkData = new byte[chunkSize];

                in.readFully(chunkData);

                // Store according to index, not arrival order
                chunks[chunkIndex] = chunkData;

                System.out.println(
                        "Received chunk " + chunkIndex +
                                " (" + chunkSize + " bytes)"
                );

                // Request another chunk
                if (i < numberOfChunks - 1) {
                    send(out, "next");
                }
            }

            // Combine chunks in their original order
            try (FileOutputStream file =
                         new FileOutputStream("downloaded_" + serverFileName)) {

                for (byte[] chunk : chunks) {
                    file.write(chunk);
                }
            }

            System.out.println("Download complete");

            // Close connection
            send(out, "close");
        }
    }
}
