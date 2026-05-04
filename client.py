import Pyro5.api
import threading

import time, random

@Pyro5.api.expose
class Raft:
     
    @Pyro5.api.callback
    def __init__(self, id):

        self._id = id

        self._isleader = False
        self.running = True

        self.last_heartbeat = time.time()

        self._timeout = random.uniform(1.5, 3.0)

        self._votes = 0

        self._listProcess = []

    @Pyro5.api.callback
    def get_id(self):
        return self._id

    @Pyro5.api.callback
    def run_leader(self):
        print(f'VIROU LÍDER\n')


    @Pyro5.api.callback
    def run_follower(self):
        print(f'Voce virou seguidor')
       

daemon = Pyro5.api.Daemon()

callback_client = Raft(1)
callback_client = daemon.register(callback_client)

thread = threading.Thread(target=daemon.requestLoop)
thread.daemon = True
thread.start()


uri = Pyro5.api.locate_ns().lookup("servidor")

proxy = Pyro5.api.Proxy(uri)

resposta = proxy.registrar_cliente(callback_client)
print(resposta)
