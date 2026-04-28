import Pyro5.api
import threading


@Pyro5.api.expose
class ClienteCallback:

    @Pyro5.api.callback
    def notificacao(self, mensagem):
        print('Mensagem do servidor: ')
        print(mensagem)

daemon = Pyro5.api.Daemon()

callback_obj = ClienteCallback()

callback_uri = daemon.register(callback_obj)

thread = threading.Thread(target=daemon.requestLoop)
thread.daemon = True
thread.start()


uri = Pyro5.api.locate_ns().lookup("servidor")

proxy = Pyro5.api.Proxy(uri)

# print(proxy.soma(10, 20))
# print(proxy.hello())

resposta = proxy.registrar_cliente(callback_obj)
print(resposta)

# servidor_nomes = Pyro5.api.locate_ns()
# print('Servidor de nomes: ', servidor_nomes)