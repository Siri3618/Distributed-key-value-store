package client;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.util.Scanner;

/**
 * KVClient provides an interactive Command Line Interface (CLI) to communicate with the KV cluster.
 */
public class KVClient {
    private final String host;
    private final int port;

    public KVClient(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public void start() {
        System.out.println("=================================================");
        System.out.println("   Distributed Key-Value Store Interactive CLI   ");
        System.out.println("=================================================");
        System.out.println("Connected to node at " + host + ":" + port);
        printHelp();

        try (Scanner scanner = new Scanner(System.in)) {
            while (true) {
                System.out.print("\nkv-store> ");
                if (!scanner.hasNextLine()) break;
                String command = scanner.nextLine().trim();

                if (command.isEmpty()) continue;
                if ("EXIT".equalsIgnoreCase(command) || "QUIT".equalsIgnoreCase(command)) {
                    System.out.println("Exiting client. Goodbye!");
                    break;
                }
                if ("HELP".equalsIgnoreCase(command)) {
                    printHelp();
                    continue;
                }

                // Send the command and print the result
                sendCommand(command);
            }
        }
    }

    private void sendCommand(String command) {
        try (Socket socket = new Socket(host, port);
             PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
             BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()))) {
            
            socket.setSoTimeout(5000); // 5-second response timeout
            out.println(command);
            String response = in.readLine();
            if (response == null) {
                System.out.println("[Error] Connection closed by server.");
            } else {
                System.out.println(response);
            }
        } catch (Exception e) {
            System.err.println("[Connection Error] Could not reach node: " + e.getMessage());
        }
    }

    private void printHelp() {
        System.out.println("\nAvailable Commands:");
        System.out.println("  PUT <key> <value>       - Inserts or updates a key-value pair");
        System.out.println("  GET <key>               - Retrieves the value associated with the key");
        System.out.println("  DELETE <key>            - Deletes the key-value pair");
        System.out.println("  PING                    - Tests server connectivity");
        System.out.println("  CONFIG_RING <vnodes>    - Updates the consistent hash ring size");
        System.out.println("  HELP                    - Prints this list of commands");
        System.out.println("  EXIT / QUIT             - Closes the CLI client");
    }

    /**
     * Launch the client CLI.
     * Arguments: [host] [port]
     * Default: localhost 8001
     */
    public static void main(String[] args) {
        String host = "localhost";
        int port = 8001;

        if (args.length >= 2) {
            host = args[0];
            port = Integer.parseInt(args[1]);
        } else if (args.length == 1) {
            port = Integer.parseInt(args[0]);
        }

        KVClient client = new KVClient(host, port);
        client.start();
    }
}
