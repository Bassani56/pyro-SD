import Pyro5.api
import threading

import time, random

@Pyro5.api.expose
class Raft:
     
    # @Pyro5.api.callback
    def __init__(self, id):
        self._id = id

        self._isleader = False
        self.running = True

        self._last_heartbeat = time.time()

        self._timeout = random.uniform(0.150, 0.300)

        self._votes = 0

        self._my_uri = None
        self._listProcess = []
        self._voted_for = None

        self._flag = True
        self._count_heartbeat = 0

    def setMyUri(self, callback_uri):
        self._my_uri = callback_uri

    def setListProcess(self, listProcess):
        for uri in listProcess:
            proxy = Pyro5.api.Proxy(uri)

            if proxy.get_id() != self._id:
                self._listProcess.append(str(uri))

        print(f'Processo {self._id} conectado aos outros processos')

    def set_heartbeat(self):
        self._last_heartbeat = time.time()

    def get_heartbeat(self):
        return self._last_heartbeat

       # @Pyro5.api.callback
    def get_id(self):
        return self._id

    def receive_vote(self):
        self._votes += 1
        print(f'Processo {self._id} possui {self._votes} votos')

    def receive_heartbeat(self, leader_id):
        self._last_heartbeat = time.time()

        print(f'Follower {self._id} recebeu heartbeat do líder {leader_id}')
        self._voted_for = None

    def request_vote(self, candidate_uri):
        candidato = Pyro5.api.Proxy(candidate_uri)

        candidate_id = candidato.get_id()

        # já votou?
        if self._voted_for is None:
            self._voted_for = candidate_id

            print(f'Processo {self._id} votou em {candidate_id}')

            candidato.receive_vote()

        else:
            print(f'Processo {self._id} já votou')

    def become_leader(self):
        self._isleader = True

        thread = threading.Thread(target=self.run_leader)
        thread.start()

    def become_follower(self):
        self._isleader = False
        self._last_heartbeat = time.time()

        thread = threading.Thread(target=self.run_follower)
        thread.start()

    # @Pyro5.api.callback
    def run_leader(self):
        print(f'\nPROCESSO {self._id} VIROU LÍDER\n')
        start = time.time()

        while self.running and self._isleader:
            #simula a queda do lider
            if time.time() - start > 6:
                # self.running = False    
                self._isleader = False
                self.become_follower()
                break
            
            self._flag = False

            for uri in self._listProcess:
                proxy = Pyro5.api.Proxy(uri)
                # evita adicionar a si mesmo
                if proxy.get_id() != self._id:
                    proxy.receive_heartbeat(self._id)

            
                   
    # @Pyro5.api.callback
    def run_follower(self):
        print(f'Virou follower')
        while self.running:
            elapsed = time.time() - self._last_heartbeat
            self._timeout = random.uniform(0.150, 0.300)

            if elapsed > self._timeout:
                self._last_heartbeat = time.time()
                print(f'\nProcesso {self._id} virou CANDIDATO\n')
                self._votes = 1  # vota em si mesmo

                for uri in self._listProcess:
                    proxy = Pyro5.api.Proxy(uri)
                    proxy.request_vote(self._my_uri)
        
                # time.sleep(0.1)

                if self._votes >= 3:
                    self.become_leader()
                    break

                else:
                    self._votes = 0
                    print(f'Processo {self._id} perdeu eleição')
                    self._last_heartbeat = time.time()

            time.sleep(0.1)
       

daemon = Pyro5.api.Daemon()

objeto_client = Raft(2)
callback_uri = daemon.register(objeto_client)

thread = threading.Thread(target=daemon.requestLoop)
thread.daemon = True
thread.start()

# uri = Pyro5.api.locate_ns().lookup("servidor")
uri = "PYRO:meu.servidor@localhost:9090"
proxy = Pyro5.api.Proxy(uri)

resposta = proxy.registrar_cliente(callback_uri)
print(resposta)

# proxy.iniciar_cluster(callback_uri)
# print('iniciou')

while True:
    time.sleep(1)