import time
import random
import threading


class Raft:

    def __init__(self, id):

        self._id = id

        self._isleader = False
        self.running = True

        self.last_heartbeat = time.time()

        self._timeout = random.uniform(1.5, 3.0)

        self._votes = 0

        self._listProcess = []


    # HEARTBEAT DO LÍDER
    def receive_heartbeat(self, leader_id):

        self.last_heartbeat = time.time()

        print(f'Follower {self._id} recebeu heartbeat do líder {leader_id}')


    # PEDIDO DE VOTO
    def request_vote(self, candidate_id):

        print(f'Processo {self._id} votou em {candidate_id}')

        self._listProcess[candidate_id].receive_vote()


    # RECEBE VOTO
    def receive_vote(self):

        self._votes += 1

        print(f'Líder {self._id} possui {self._votes} votos')


    # LOOP DO LÍDER
    def run_leader(self):

        print(f'\nPROCESSO {self._id} VIROU LÍDER\n')

        start = time.time()

        while self.running and self._isleader:

            if time.time() - start > 6:
                self.running = False    
                self._isleader = False

                
            time.sleep(0.5)

            for process in self._listProcess:

                if process._id != self._id:

                    process.receive_heartbeat(self._id)


    # LOOP FOLLOWER
    def run_follower(self):

        while self.running:

            elapsed = time.time() - self.last_heartbeat

            # timeout -> eleição
            if elapsed > self._timeout:

                print(f'\nProcesso {self._id} virou CANDIDATO\n')

                self._votes = 1  # vota em si mesmo

                # pede votos
                for process in self._listProcess:

                    if process._id != self._id:

                        process.request_vote(self._id)

                time.sleep(0.2)

                # maioria
                if self._votes >= 3:

                    self._isleader = True

                    self.run_leader()

                    break

                else:

                    print(f'Processo {self._id} perdeu eleição')

                    self.last_heartbeat = time.time()

            time.sleep(0.1)



# =========================

list_process = []

for i in range(4):

    list_process.append(Raft(i))


for p in list_process:

    p._listProcess = list_process


# líder inicial
leader = random.randint(0, 3)

list_process[leader]._isleader = True

print(f'Processo {leader} começou líder')


threads = []

for process in list_process:

    if process._isleader:

        t = threading.Thread(target=process.run_leader)

    else:

        t = threading.Thread(target=process.run_follower)

    t.start()

    threads.append(t)