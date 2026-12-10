#!/usr/bin/env python3
"""
Reliable UDP echo server (v2): immediate ACKs, in-order delivery,
echo replies retransmitted until confirmed.
"""

import argparse
import socket
import time

from rdt import DATA, ACK, ECHO, ECHO_ACK, make_packet, parse_packet

MAX_TRIES = 30


def run_server(port, rto):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(('0.0.0.0', port))
    print(f"[SERVER] Reliable UDP echo server listening on port {port} (echo timeout {rto}s)")

    sessions = {}  # addr -> {'session', 'expected', 'buffer', 'pending'}

    try:
        while True:
            # Sleep until a packet arrives or the next echo timer expires
            due = [e['sent'] + rto for st in sessions.values() for e in st['pending'].values()]
            sock.settimeout(max(0.01, min(due) - time.time()) if due else None)
            try:
                data, addr = sock.recvfrom(65535)
            except socket.timeout:
                data = None
            except ConnectionResetError:
                continue

            if data is not None:
                pkt = parse_packet(data)
                if pkt is None:
                    print(f"[SERVER] Dropped corrupted packet from {addr[0]}:{addr[1]}")
                else:
                    ptype, session, seq, payload = pkt
                    st = sessions.get(addr)

                    if ptype == DATA:
                        if st is None or st['session'] != session:
                            st = {'session': session, 'expected': 0, 'buffer': {}, 'pending': {}}
                            sessions[addr] = st
                            print(f"[SERVER] New session {session} from {addr[0]}:{addr[1]}")

                        # ACK every valid DATA packet right away, even duplicates
                        sock.sendto(make_packet(ACK, session, seq), addr)

                        if seq < st['expected'] or seq in st['buffer']:
                            print(f"[SERVER] Duplicate #{seq}, ACKed again")
                        else:
                            st['buffer'][seq] = payload
                            if seq > st['expected']:
                                print(f"[SERVER] Out of order #{seq} (expected #{st['expected']}), buffered")
                            # Deliver everything that is now in order and send the echoes
                            while st['expected'] in st['buffer']:
                                n = st['expected']
                                text = st['buffer'].pop(n).decode('utf-8', errors='replace')
                                stamp = time.strftime("%Y-%m-%d %H:%M:%S")
                                reply = f"[ECHO #{n} at {stamp}] {text}".encode('utf-8')
                                st['expected'] += 1
                                print(f"[SERVER] Delivered #{n}: {text}")
                                sock.sendto(make_packet(ECHO, session, n, reply), addr)
                                st['pending'][n] = {'reply': reply, 'sent': time.time(), 'tries': 1}

                    elif ptype == ECHO_ACK and st is not None and st['session'] == session:
                        st['pending'].pop(seq, None)

            # Retransmit echoes that were not confirmed in time
            now = time.time()
            for addr, st in sessions.items():
                for n, e in list(st['pending'].items()):
                    if now - e['sent'] >= rto:
                        if e['tries'] >= MAX_TRIES:
                            del st['pending'][n]
                            continue
                        print(f"[SERVER] Echo #{n} not confirmed, retransmitting")
                        sock.sendto(make_packet(ECHO, st['session'], n, e['reply']), addr)
                        e['sent'] = now
                        e['tries'] += 1
    except KeyboardInterrupt:
        print("\n[SERVER] Shutting down...")
    finally:
        sock.close()


def main():
    parser = argparse.ArgumentParser(description='Reliable UDP Echo Server (v2)')
    parser.add_argument('--port', type=int, default=9999, help='Port to listen on (default: 9999)')
    parser.add_argument('--rto', type=float, default=4.5, help='Echo retransmission timeout (s)')
    args = parser.parse_args()
    run_server(args.port, args.rto)


if __name__ == '__main__':
    main()
