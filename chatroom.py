
import select
from socket import *
import threading
import socket


class ServerTCP:
    def __init__(self, server_port):
        self.server_port = server_port
        self.addr = socket.gethostbyname(socket.gethostname())
        self.server_socket = None
        self.clients = {}
        self.run_event = threading.Event()
        self.handle_event = threading.Event()

        #This boolean will be used to track if the server is running.
        self.is_running = True

        self.server_socket = socket.socket(AF_INET, SOCK_STREAM)
        self.server_socket.bind((self.addr, self.server_port))

    def accept_client(self):
        if select.select([self.server_socket],[],[],1)[0]:
            clientSocket, address = self.server_socket.accept()
            # Receive the client's name (assuming the client sends their name upon connecting)
            clientName = clientSocket.recv(2048).decode()

            #If the name isn't unique, return false and close socket. 
            if clientName in self.clients.values():
                print(f"{clientName} is already taken")
                # Close the connection since the name is taken
                clientSocket.sendall("Name already taken".encode())
                clientSocket.close()
                return False
                
            else:
                # If the name is unique, welcome the client and add to dictionary
                response = "Welcome"
                clientSocket.sendall(response.encode())
                self.clients[clientSocket] = clientName
                self.broadcast(clientSocket, "join")
                return True
            


    def close_client(self, client_socket):
        try:
            self.broadcast(client_socket, "exit")
            self.clients.pop(client_socket)   
            client_socket.close()
            return True
        
        except Exception as e:
            print(f"An error occurred while closing client socket: {e}")
            return False

    def broadcast(self, client_socket_sent, message):
        #Get the client's name associated with the client_socket_sent to make sure you do not broadcast to them later.
        client_name = self.clients[client_socket_sent]
        #Checking which broadcast message to send
        if message == "join":
            broadcast_message = f"User {client_name} joined"
            print(broadcast_message)
        elif message == 'exit':
            broadcast_message = f"User {client_name} left"
            print(broadcast_message)
        else:
            broadcast_message = f"{client_name}: {message}"
            print(broadcast_message)


        #send the broadcast message to all connected clients except the sender
        for client_socket in self.clients:
            #making sure we do not do it if we are on the client who sent the message.
            if client_socket != client_socket_sent:
                try:
                    client_socket.sendall(broadcast_message.encode())
                except Exception as e:
                    print(f"Error sending message to {self.clients[client_socket]}: {e}")


    def shutdown(self):
        #close all client sockets
        for client_socket in self.clients.keys():
            client_socket.send("server-shutdown".encode())
            client_socket.close()
        self.clients.clear()
        self.run_event.set()  # Set the run_event to stop the server
        self.handle_event.set()  # Set the handle_event to stop handling client messages
        self.server_socket.close()


    def get_clients_number(self):
        return len(self.clients)

    def handle_client(self, client_socket):
        while not self.handle_event.is_set():
            try:
                # Listen for messages from the client
                if select.select([client_socket], [], [], 1)[0]:
                    message = client_socket.recv(2048).decode()
                    self.broadcast(message)

                    #check if client is exiting
                    if message == 'exit':
                        self.close_client(client_socket)
                      
                        break                        
            except Exception as e:
                print(f"Error handling client {self.clients[client_socket]}: {e}")
                break   
    
    def run(self):
        print("\nTCP CHATROOM")
        print('\nThis is the server side.\n Ready to receive connections on port', self.server_port)
        self.server_socket.listen()

        self.run_event.clear()  # Clear the run_event to allow the server to start
        self.handle_event.clear()  # Clear the handle_event to allow handling client messages
        while not self.run_event.is_set():  # Continue running until the run_event is set
            try:
                # Call accept_client to handle new incoming client connections
                if self.accept_client():
                    client_socket = list(self.clients.keys())[-1]
                    client_thread = threading.Thread(target=self.handle_client, args=(client_socket,)) #might need to remove comma
                    client_thread.start()
                        
            except KeyboardInterrupt:
                print("KeyboardInterrupt received. Shutting down the server...")
                
                break
            except Exception as e:break
        self.shutdown()

class ClientTCP:
    def __init__(self, client_name, server_port):
        self.server_addr = socket.gethostbyname(socket.gethostname())
        self.server_port = server_port
        self.client_name = client_name
        self.client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.exit_run = threading.Event()
        self.exit_receive = threading.Event()


    def connect_server(self):
        try:
            # Connect to the server at the given address and port
            self.client_socket.connect((self.server_addr, self.server_port))
            # Send client name to the server
            self.client_socket.send(self.client_name.encode())
            # Receive the server's response
            response = self.client_socket.recv(2048).decode()
            if "Welcome" in response:
                print(response)  # Welcome message from server
                return True
            else:
                print(response)  # Handle any other server response (e.g., "Name already taken")
                return False
        except Exception as e:
            print(f"Failed to connect to server: {e}")
            return False


    def send(self, text):
        try:
            # Send the message to the server
            self.client_socket.send(text.encode())
        except Exception as e:
            print(f"Failed to send message: {e}")

    def receive(self):
        while not self.exit_receive.is_set():  # Loop until the exit_receive event is set
            try:
                if select.select([self.client_socket],[],[],1)[0]:
                    message = self.client_socket.recv(1024).decode()
                    if message == 'server-shutdown':
                        print("Server is shutting down. Disconnecting...")
                        self.exit_run.set()  # Stop the client's run loop
                        self.exit_receive.set()  # Stop receiving messages
                        break
                    print(message)  # Display message received from server
            except:
                break

    def run(self):
        if self.connect_server():
            # Start the receive method in a separate thread to handle incoming messages
            recieve_thread = threading.Thread(target=self.receive, daemon=True).start()
            try:
                while not self.exit_run.is_set():  # Main loop for sending messages
                    text = input()  # User input to send messages
                    if text.lower() == 'exit':
                        self.send('exit')  # Notify server the client is leaving
                        self.exit_receive.set()  # Stop receiving messages
                        break
                    self.send(text)
                recieve_thread.join()
            except KeyboardInterrupt:
                print("\nDisconnecting from server...")
                self.send('exit')  # Notify server of client's exit
                self.exit_receive.set()  # Stop receiving messages
                self.exit_run.set()
    

class ServerUDP:
    def __init__(self, server_port):
        self.server_port = server_port
        self.addr = socket.gethostbyname(socket.gethostname())
        self.server_socket = None
        self.clients = {}  # Key: client address, Value: client name
        self.messages = []  # List to store broadcast messages

        # Create a UDP socket
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.server_socket.bind((self.addr, self.server_port))

    def accept_client(self, client_addr, message):
        client_name,msg = message.split(":")

        # If the name is already in use, reject the connection
        if client_name in self.clients.values():
            self.server_socket.sendto(b"Name already taken", client_addr)
            return False
        
        # Welcome the client and add to dictionary
        self.server_socket.sendto(b"Welcome", client_addr)
        self.clients[client_addr] = client_name
        self.messages.append((client_addr, f"User {client_name} joined"))

        # Broadcast the join message to all clients
        self.broadcast()

        return True

    def close_client(self, client_addr):
        if client_addr in self.clients:
            client_name = self.clients.pop(client_addr)
            self.messages.append((client_addr, f"User {client_name} left"))
            self.broadcast()
            return True
        return False

    def broadcast(self):
        # Broadcast the most recent message to all clients
        if self.messages:
            sender_addr, message = self.messages[-1]
            for client_addr in self.clients:
                if client_addr != sender_addr:
                    try:
                        self.server_socket.sendto(message.encode(), client_addr)
                    except Exception as e:
                        print(f"Error sending message to {self.clients[client_addr]}: {e}")

    def shutdown(self):
        # Broadcast server shutdown message
        shutdown_message = "server-shutdown"
        for client_addr in list(self.clients):
            self.server_socket.sendto(shutdown_message.encode(), client_addr)
            self.close_client(client_addr)
        self.server_socket.close()
        print("Server shutdown complete.")

    def get_clients_number(self):
        return len(self.clients)

    def run(self):
        print(f"UDP server running at {self.addr}:{self.server_port}")

        while True:
            try:
                if select.select([self.server_socket],[],[],1)[0]:
                    message, client_addr = self.server_socket.recvfrom(1024)
                    message = message.decode()

                    if "join" in message:
                        self.accept_client(client_addr, message)
                    elif "exit" in message:
                        self.close_client(client_addr)
                    elif client_addr in self.clients:
                        self.messages.append((client_addr, message))
                        self.broadcast()
            except KeyboardInterrupt:
                print("Shutting down server...")
                break
            except Exception as e: break
        self.shutdown() 

class ClientUDP:
    def __init__(self, client_name, server_port):
        self.server_addr = socket.gethostbyname(socket.gethostname())
        self.server_port = server_port
        self.client_name = client_name
        self.client_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.exit_run = threading.Event()
        self.exit_receive = threading.Event()

    def connect_server(self):
        try:
            # Send join request to the server
            join_message = f"{self.client_name}:join"
            self.client_socket.sendto(join_message.encode(), (self.server_addr, self.server_port))

            # Wait for a response from the server
            response, _ = self.client_socket.recvfrom(1024)
            if b"Welcome" in response:
                print("Connected to the server.")
                return True
            else:
                print(response.decode())
                return False
        except Exception as e:
            print(f"Failed to connect to server: {e}")
            return False

    def send(self, text):
        try:
            # Send the message to the server
            message = f"{self.client_name}:{text}"
            self.client_socket.sendto(message.encode(), (self.server_addr, self.server_port))
        except Exception as e:
            print(f"Failed to send message: {e}")

    def receive(self):
        try:
            while not self.exit_receive.is_set():
                if select.select([self.client_socket], [], [], 1)[0]:
                    message, _ = self.client_socket.recvfrom(1024)
                    message = message.decode()
                    
                    if message == "server-shutdown":
                        print("Server is shutting down. Disconnecting...")
                        self.exit_run.set()
                        self.exit_receive.set()
                        break
                    else:
                        print(message)  # Display message received from server
        except Exception as e:
            print(f"Error receiving message: {e}")
        finally:
            self.client_socket.close()

    def run(self):
        if self.connect_server():
            # Start the receive method in a separate thread
            threading.Thread(target=self.receive, daemon=True).start()
            try:
                while not self.exit_run.is_set():
                    text = input()
                    if text.lower() == 'exit':
                        self.send('exit')
                        self.exit_receive.set()
                        break
                    self.send(text)
            except KeyboardInterrupt:
                print("\nDisconnecting from server...")
                self.send('exit')
                self.exit_receive.set()
            finally:
                self.client_socket.close()
        else:
            print("Failed to connect to server. Exiting...")

