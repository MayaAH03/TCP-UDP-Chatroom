# to run in terminal: python server.py
from chatroom import ServerTCP
server = ServerTCP(12345)
server.run()

class ServerTCP:
    def __init__(self, server_port):
        self.server_port = server_port
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.clients = {}
        self.run_event = threading.Event()
        self.handle_event = threading.Event()

        localAddr = socket.gethostbyname(socket.gethostname()) 
        self.server_socket.bind((localAddr,self.server_port))
       

        
    def accept_client(self):
        
        client_socket, client_address = self.server_socket.accept()
        if select.select([client_socket], [], [], 1)[0]:
            name = client_socket.recv(2048).decode()

            if name in self.clients.values():
                response = "Name already taken"
                client_socket.sendall(response.encode())
                # immediately close the socket for an invalid name
                client_socket.close()
                return False
            else:
                response = "Welcome"
                client_socket.sendall(response.encode())
                self.clients[client_socket] = name
                self.broadcast(client_socket, "join")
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
        user = self.clients[client_socket_sent]

        if message == "join":
            response = f"User {user} joined."
            print(response)
        elif message == "exit":
            response = f"User {user} left."
            print(response)
        else:
            response = f"{user}: {message}"
            print(response)

        for client in self.clients:
            # dont send the msg to the sender client
            if client != client_socket_sent:
                try: 
                    client.sendall(response.encode())
                except:
                    print("Couldn't broadcast.")
                    self.close_client(client)

    def shutdown(self):
        # send shutdown msg to all client and close their sockets
        response = "server-shutdown"
        self.broadcast(self.server_socket, response)
        
        # set all threading events to stop server operation and close server socket
        self.run_event.set()
        self.handle_event.set()
        self.server_socket.close()

    def get_clients_number(self):
        return len(self.clients)
    
    def handle_client(self, client_socket):
        while not self.handle_event.is_set():
            try:
                if select.select([client_socket], [], [], 1)[0]:
                    # get the message from the client without the name part
                    message = client_socket.recv(2048).decode()
                    self.broadcast(client_socket, message)

                    # always check for the exit condition
                    if message == "exit":
                        self.close_client(client_socket)
                        self.handle_event.set() 
                        break
            except Exception as e:
                print(f"Something went wrong: {e}")
                self.close_client()
                self.handle_event.set() 
                break

    def run(self):
        print(f"TCP CHATROOM\nThis is the server side.\nI am ready to receive connections on port {self.server_port}\nPress Ctrl+C to shut down the server\nWaiting for clients to connect...\n\n")
        self.server_socket.listen()
        

        self.run_event.clear()
        self.handle_event.clear()

        while not self.run_event.is_set():
            try:
                if self.accept_client():
                    client_socket = list(self.clients.keys())[-1]
                    client_thread = threading.Thread(target=self.handle_client, args=(client_socket,)) #might need to remove comma
                    client_thread.start()
            except KeyboardInterrupt:
                print("Shutting down the server.")
                self.run_event.set()
                self.handle_event.set()
                self.shutdown()
                client_thread.join()
                break

            except Exception as e:
                print(f"Something went wrong while trying to start server: {e}")
                print("Shutting down the server.")
                self.run_event.set()
                self.handle_event.set()
                self.shutdown()
                client_thread.join()

class ClientTCP:
    def __init__(self, client_name, server_port):
        localAddr = socket.gethostbyname(socket.gethostname())

        self.server_addr = localAddr
        self.client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_port = server_port
        self.client_name = client_name

        self.exit_run = threading.Event()
        self.exit_receive = threading.Event()

    def connect_server(self):
        try:
            print("Attempting to connect to server...")
            self.client_socket.connect((self.server_addr, self.server_port))
            self.send(self.client_name)
            message = self.client_socket.recv(2048).decode()
            print(message)
            if "Welcome" in message:
                return True
            else:
                return False
        
        except Exception:
            print("Couldn't establish connection.")
            return False

    def send(self, text):
        try:
            self.client_socket.sendall(text.encode())
        except Exception:
            print("Couldn't send message.")


    def receive(self):
        while not self.exit_receive.is_set():
            try:
                if select.select([self.client_socket], [], [], 1)[0]:
                    sys.stdout.write('\r' + ' ' * (len(self.client_name + ': ')) + '\r')
                    message = self.client_socket.recv(2048).decode()
                    
                    if message == "server-shutdown" or not message:
                        self.exit_receive.set()
                        self.exit_run.set()
                        self.send('exit')
                        break
                    else:
                        sys.stdout.write('\r' + ' ' * (len(self.client_name + ': ')) + '\r')
                        print(message)
                        
                    self.input_prompt()
            except Exception as e:
                print(f"Exception occurred: {e}")
   
    def input_prompt(self):
        sys.stdout.write(f"{self.client_name}: ")
        sys.stdout.flush()

    def run(self):
        print("TCP CHATROOM\nThis is the client side.")

       
        if self.connect_server():
            try:
                server_messages = threading.Thread(target=self.receive, args=())
                server_messages.start()
                while not self.exit_run.is_set():
                    self.input_prompt()
                    msg = input()

                    if msg.strip().lower() == "exit":
                        print("Exiting chatroom...")
                        self.send("exit")
                        self.exit_receive.set()
                        self.exit_run.set()
                        break
                    
                    self.send(msg)

            except KeyboardInterrupt:
                self.send('exit')
                print("Error: keyboard interrupted.")
                self.exit_run.set()
                self.exit_receive.set()

            except Exception as e:
                print(f"Error occured: {e}")
                self.exit_receive.set()
                self.exit_run.set()

            finally:          
                self.send("exit")
                self.exit_receive.set()
                self.exit_run.set()
                print("Client shutting down...")
                server_messages.join()