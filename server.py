import Pyro5.api
import random
import threading
import time

list_process = []

id_lider = random.randint(0, 3)

@Pyro5.api.expose
class Servidor:

    def registrar_cliente(self, callback_uri):

        global list_process

        callback = Pyro5.api.Proxy(callback_uri)

        list_process.append(callback_uri)

        print(f'Cliente {callback.get_id()} conectado')
        print(f'Total conectados: {len(list_process)}')

        # quando todos conectarem
        if len(list_process) == 4:
            print('\nTODOS PROCESSOS CONECTADOS\n')

        return "Cliente registrado"


    def iniciar_cluster(self, callback_uri):
        global id_lider
        global list_process

        time.sleep(1)

        
        callback = Pyro5.api.Proxy(callback_uri)
        callback.setMyUri(callback_uri)

        callback.setListProcess(list_process)
        
        if callback.get_id() == id_lider:
            callback.become_leader()

        else:
            callback.become_follower()


daemon = Pyro5.api.Daemon()

ns = Pyro5.api.locate_ns()

uri = daemon.register(Servidor())

ns.register("servidor", uri)

print("Servidor aguardando processos...")

daemon.requestLoop()