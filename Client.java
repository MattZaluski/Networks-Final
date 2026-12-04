import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.Scanner;

public class Client {
    public static void main(String[] args) {
        try (Scanner keyboard = new Scanner(System.in);
             Socket socket = new Socket("127.0.0.1", 12000);
             DataInputStream in = new DataInputStream(socket.getInputStream());
             DataOutputStream out = new DataOutputStream(socket.getOutputStream())) {
            out.writeUTF("rdy");
            if (!in.readUTF().equals("rdy")) return;
            System.out.print("Filename to download: ");
            out.writeUTF(keyboard.nextLine());
            String filename = in.readUTF();
            if (filename.startsWith("ERROR:")) {
                System.out.println(filename);
                return;
            }
            System.out.print("Number of chunks (minimum 100): ");
            int requested = Integer.parseInt(keyboard.nextLine());
            out.writeInt(requested);
            int chunks = in.readInt();
            System.out.println("Receiving " + chunks + " chunks in random order");
            byte[][] pieces = new byte[chunks][];
            out.writeUTF("rdyD");
            for (int i = 0; i < chunks; i++) {
                int index = in.readInt();
                int size = in.readInt();
                if (index < 0 || index >= chunks || size < 0 || pieces[index] != null)
                    throw new IOException("Invalid chunk information");
                pieces[index] = new byte[size];
                in.readFully(pieces[index]);
                System.out.println("Received chunk " + index + " (" + size + " bytes)");
                if (i < chunks - 1) out.writeUTF("next");
            }
            Path downloads = Paths.get("downloads");
            Files.createDirectories(downloads);
            Path destination = downloads.resolve(Paths.get(filename).getFileName());
            try (OutputStream fileOut = Files.newOutputStream(destination)) {
                for (byte[] piece : pieces) fileOut.write(piece);
            }
            out.writeUTF("close");
            System.out.println("Reconstructed file: " + destination);
        } catch (IOException | NumberFormatException e) {
            System.out.println("Client error: " + e.getMessage());
        }
    }
}
