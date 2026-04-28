import Pyro5.api

@Pyro5.api.expose
class Calculadora:
    def soma(self, a, b):
        return a + b

    def hello(self):
        return "hello"
    
@Pyro5.api.expose
class Servidor:
    def registrar_cliente(self, callback):
        print("Cliente registrado")

        callback.notificacao("Olá cliente! ")

        return "callback enviado"

daemon = Pyro5.api.Daemon()

ns = Pyro5.api.locate_ns()

uri = daemon.register(Calculadora)
uri2 = daemon.register(Servidor())

ns.register("servidor", uri2)

# ns.register("calculadora", uri)

# print("Servidor pronto.")
# print('Nº registros: ', ns.count())
# print("registros: ", ns.list())
# print("lookup: ", ns.lookup("calculadora"))

daemon.requestLoop()