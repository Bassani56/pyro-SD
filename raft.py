import threading
import time
import random

class Raft:
    def __init__(self, id):
        self.id = id

        # timeout aleatório entre 150ms e 300ms
        self.timeout = random.uniform(0.150, 0.300)

        self.last_heartbeat = time.time()

        self.role = "follower"   # follower | leader
        self.running = True

        self.lock = threading.Lock()

    def receive_heartbeat(self):
        with self.lock:
            self.last_heartbeat = time.time()

    def send_heartbeat(self, cluster):
        print(f"[LÍDER {self.id}] enviando heartbeat")

        for processo in cluster:
            if processo != self and processo.running:
                processo.receive_heartbeat()

    def become_leader(self, cluster):
        for processo in cluster:
            processo.role = "follower"

        self.role = "leader"

        print(f"\n>>>>>>>> PROCESSO {self.id} VIROU LÍDER <<<<<<<<\n")

    def run(self, cluster):
        while self.running:

            time.sleep(0.05)

            # comportamento do líder
            if self.role == "leader":

                self.send_heartbeat(cluster)

                time.sleep(0.1)

            # comportamento follower
            else:

                tempo_sem_heartbeat = time.time() - self.last_heartbeat

                if tempo_sem_heartbeat > self.timeout:

                    print(f"[Processo {self.id}] timeout esgotou")

                    # tenta virar líder
                    self.become_leader(cluster)

                    # reseta heartbeat
                    self.last_heartbeat = time.time()

        print(f"[Processo {self.id}] FINALIZADO")


# -----------------------------
# cria cluster
# -----------------------------

processos = [Raft(i) for i in range(4)]

# escolhe líder inicial
lider_inicial = random.choice(processos)
lider_inicial.role = "leader"

print(f"\nLÍDER INICIAL: {lider_inicial.id}\n")

# inicia threads
threads = []

for processo in processos:

    t = threading.Thread(
        target=processo.run,
        args=(processos,)
    )

    t.start()

    threads.append(t)

# -----------------------------
# deixa o líder funcionar 10s
# -----------------------------

time.sleep(10)

print("\n==============================")
print(f"LÍDER {lider_inicial.id} CAIU")
print("==============================\n")

# "derruba" o líder
lider_inicial.running = False

# -----------------------------
# continua simulação
# -----------------------------

time.sleep(10)

# encerra tudo
for processo in processos:
    processo.running = False

for t in threads:
    t.join()

print("\nSIMULAÇÃO FINALIZADA")