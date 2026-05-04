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

        self._timeout = random.uniform(1.5, 3.0)

        self._votes = 0

        self._listProcess = []
        self._my_uri = None

    def setMyUri(self, callback_uri):
        self._my_uri = callback_uri

    def setListProcess(self, listProcess):
        for uri in listProcess:

            proxy = Pyro5.api.Proxy(uri)

            # evita adicionar a si mesmo
            if proxy.get_id() != self._id:
                self._listProcess.append(proxy)

        print(f'Processo {self._id} conectado aos outros processos')


    def receive_heartbeat(self, leader_id):

        self._last_heartbeat = time.time()

        print(f'Follower {self._id} recebeu heartbeat do líder {leader_id}')


    def request_vote(self, candidate_uri):
        candidato = Pyro5.api.Proxy(candidate_uri)

        print(f'Processo {self._id} votou em {candidato._id}')

        candidato.receive_vote()


    def receive_vote(self):
        self._votes += 1

        print(f'Líder {self._id} possui {self._votes} votos')



    def set_heartbeat(self):
        self._last_heartbeat = time.time()


    def get_heartbeat(self):
        return self._last_heartbeat

    # @Pyro5.api.callback
    def get_id(self):
        return self._id


    def become_leader(self):

        self._isleader = True

        thread = threading.Thread(target=self.run_leader)

        thread.start()


    def become_follower(self):

        thread = threading.Thread(target=self.run_follower)

        thread.start()


    # @Pyro5.api.callback
    def run_leader(self):
        print(f'\nPROCESSO {self._id} VIROU LÍDER\n')

        start = time.time()

        while self.running and self._isleader:

            if time.time() - start > 6:
                self.running = False    
                self._isleader = False

                
            time.sleep(0.5)

            for proxy in self._listProcess:
                # evita adicionar a si mesmo
                if proxy.get_id() != self._id:
                    proxy.receive_heartbeat(self._my_uri)
                   

    # @Pyro5.api.callback
    def run_follower(self):
        print(f'Virou follower')
        while self.running:

            elapsed = time.time() - self._last_heartbeat

            if elapsed > self._timeout:

                print(f'\nProcesso {self._id} virou CANDIDATO\n')
                self._votes = 1  # vota em si mesmo



                # pede votos
                for proxy in self._listProcess:
                    # evita adicionar a si mesmo
                    if proxy.get_id() != self._id:
                        proxy.request_vote(self._my_uri)
        
                time.sleep(0.2)

                # maioria
                if self._votes >= 3:
                    self._isleader = True
                    self.run_leader()
                    break

                else:
                    print(f'Processo {self._id} perdeu eleição')
                    self._last_heartbeat = time.time()

            time.sleep(0.1)
       

daemon = Pyro5.api.Daemon()

objeto_client = Raft(1)
callback_uri = daemon.register(objeto_client)

thread = threading.Thread(target=daemon.requestLoop)
thread.daemon = True
thread.start()

uri = Pyro5.api.locate_ns().lookup("servidor")

proxy = Pyro5.api.Proxy(uri)

resposta = proxy.registrar_cliente(callback_uri)
print(resposta)

proxy.iniciar_cluster(callback_uri)
print('iniciou')