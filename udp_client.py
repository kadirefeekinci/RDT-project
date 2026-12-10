#!/usr/bin/env python3
"""
Reliable UDP client (v2): selective repeat for DATA, confirms every ECHO.
"""

import argparse
import random
import socket
import time

from rdt import DATA, ACK, ECHO, ECHO_ACK, make_packet, parse_packet


def run_client(server_ip, server_port, num_messages, interval, window, timeout):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    dest = (server_ip, server_port)
    session = random.getrandbits(32)
    n = num_messages

    messages = [f"Message #{i + 1} from client at {time.strftime('%H:%M:%S')}" for i in range(n)]

    data_acked = set()   
    echoes = {}          
    sent_at = {}         
    first_sent = {}
    rtts = {}
    base = 0
    next_seq = 0
    next_send_at = 0.0
    transmissions = retransmissions = corrupt_dropped = duplicate_echoes = 0

    print(f"[CLIENT] Sending {n} messages to {server_ip}:{server_port} "
          f"(window={window}, timeout={timeout}s)")
    start = time.time()

    def transmit(seq):
        sock.sendto(make_packet(DATA, session, seq, messages[seq].encode('utf-8')), dest)
        sent_at[seq] = time.time()

    try:
        while len(echoes) < n:
            now = time.time()

            while next_seq < n and next_seq < base + window and now >= next_send_at:
                transmit(next_seq)
                first_sent[next_seq] = sent_at[next_seq]
                transmissions += 1
                next_send_at = now + interval
                print(f"[CLIENT] Sent #{next_seq}")
                next_seq += 1

            for seq in list(sent_at):
                if seq not in data_acked and now - sent_at[seq] >= timeout:
                    transmit(seq)
                    transmissions += 1
                    retransmissions += 1
                    print(f"[CLIENT] Timeout, retransmitting #{seq}")

            deadlines = [t + timeout for s, t in sent_at.items() if s not in data_acked]
            if next_seq < n and next_seq < base + window:
                deadlines.append(next_send_at)
            wait = max(0.01, min(deadlines) - time.time()) if deadlines else 0.05
            sock.settimeout(wait)

            try:
                data, _ = sock.recvfrom(65535)
            except socket.timeout:
                continue

            pkt = parse_packet(data)
            if pkt is None:
                corrupt_dropped += 1
                print("[CLIENT] Dropped corrupted packet")
                continue
            ptype, pkt_session, seq, payload = pkt
            if pkt_session != session or not (0 <= seq < n):
                continue

            if ptype == ACK:
                data_acked.add(seq)
                while base in data_acked:
                    base += 1
            elif ptype == ECHO:
                # Always confirm, even duplicates (our earlier ECHO_ACK may have been lost)
                sock.sendto(make_packet(ECHO_ACK, session, seq), dest)
                if seq in echoes:
                    duplicate_echoes += 1
                else:
                    echoes[seq] = payload
                    data_acked.add(seq)
                    while base in data_acked:
                        base += 1
                    rtts[seq] = (time.time() - first_sent[seq]) * 1000
                    print(f"[CLIENT] Echo #{seq}: {payload.decode('utf-8', errors='replace')}")
    except KeyboardInterrupt:
        print("\n[CLIENT] Interrupted by user")

    total = time.time() - start
    linger_until = time.time() + 2 * timeout
    while time.time() < linger_until:
        sock.settimeout(max(0.01, linger_until - time.time()))
        try:
            data, _ = sock.recvfrom(65535)
        except socket.timeout:
            break
        pkt = parse_packet(data)
        if pkt and pkt[0] == ECHO and pkt[1] == session:
            sock.sendto(make_packet(ECHO_ACK, session, pkt[2]), dest)
    correct = sum(1 for i, e in echoes.items()
                  if e.decode('utf-8', errors='replace').endswith(messages[i]))

    print("\n" + "=" * 60)
    print("[CLIENT] STATISTICS")
    print("=" * 60)
    print(f"Echoes received:           {len(echoes)}/{n}")
    print(f"Echoes matching original:  {correct}/{n}")
    print(f"DATA transmissions:        {transmissions} ({retransmissions} retransmissions)")
    print(f"Corrupted packets dropped: {corrupt_dropped}")
    print(f"Duplicate echoes ignored:  {duplicate_echoes}")
    if rtts:
        print(f"Avg time to echo:          {sum(rtts.values()) / len(rtts):.1f} ms")
    print(f"Total time:                {total:.2f}s")
    print("=" * 60)
    sock.close()


def main():
    parser = argparse.ArgumentParser(description='Reliable UDP Client (v2)')
    parser.add_argument('--server-ip', default='127.0.0.1')
    parser.add_argument('--server-port', type=int, default=8888, help='Default: 8888 (proxy port)')
    parser.add_argument('--num-messages', type=int, default=10)
    parser.add_argument('--interval', type=float, default=0.1, help='Min gap between new packets (s)')
    parser.add_argument('--window', type=int, default=10, help='Max unacknowledged packets')
    parser.add_argument('--timeout', type=float, default=4.5, help='DATA retransmission timeout (s)')
    args = parser.parse_args()
    run_client(args.server_ip, args.server_port, args.num_messages,
               args.interval, args.window, args.timeout)


if __name__ == '__main__':
    main()
