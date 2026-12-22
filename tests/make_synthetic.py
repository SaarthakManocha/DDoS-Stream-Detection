"""Write made-up CSVs shaped like CICDDoS2019, to test the code before the real data arrives.

Run: docker compose run --rm spark python tests/make_synthetic.py
Any score on these rows is meaningless: the classes are separated by construction.
"""
import datetime
import os
import random

OUT = "data/synthetic/raw"
HEADER = ("Unnamed: 0,Flow ID, Source IP, Source Port, Destination IP, Destination Port, Protocol,"
          " Timestamp, Flow Duration, Total Fwd Packets,Flow Bytes/s, Packet Length Mean,"
          " ACK Flag Count,SimillarHTTP, Inbound, Label")
DAYS = {"01-12": ("2018-12-01 10:00:00", ["DrDoS_DNS", "DrDoS_UDP", "Syn", "UDP-lag"]),
        "03-11": ("2018-11-03 10:00:00", ["UDP", "Syn", "UDPLag", "Portmap"])}


def flow(rng, i, when, label):
    benign = label == "BENIGN"
    duration = 0 if rng.random() < 0.02 else int(rng.expovariate(1 / (2e6 if benign else 3e4)))
    packets = rng.randint(2, 40) if benign else rng.randint(2, 200)
    size = rng.gauss(300, 200) if benign else rng.gauss(600, 250)
    rate = "Infinity" if duration == 0 else f"{packets * max(size, 40) / duration * 1e6:.3f}"
    src = f"192.168.50.{rng.randint(2, 9)}" if benign else "172.16.0.5"
    sport, dport = rng.randint(1024, 65535), rng.choice([53, 80, 443, rng.randint(1, 65535)])
    return (f"{i},{src}-192.168.50.1-{sport}-{dport}-17,{src},{sport},192.168.50.1,{dport},17,"
            f"{when},{duration},{packets},{rate},{max(size, 40):.2f},{rng.randint(0, 1)},0,1,{label}")


def main():
    rng = random.Random(42)
    for day, (start, attacks) in DAYS.items():
        os.makedirs(f"{OUT}/{day}", exist_ok=True)
        now = datetime.datetime.fromisoformat(start)
        for attack in attacks:  # one attack after another, with a little benign traffic mixed in
            with open(f"{OUT}/{day}/{attack}.csv", "w") as f:
                f.write(HEADER + "\n")
                for i in range(2000):
                    now += datetime.timedelta(milliseconds=rng.randint(1, 200))
                    label = "BENIGN" if rng.random() < 0.05 else attack
                    f.write(flow(rng, i, now.isoformat(" ", "microseconds"), label) + "\n")
    print(f"Synthetic CSVs written to {OUT}")


if __name__ == "__main__":
    main()
