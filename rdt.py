#!/usr/bin/env python3
"""
Packet format shared by client and server (v2).

  | type (1B) | session (4B) | seq (4B) | payload ... | CRC32 (4B) |

Types:
  DATA     client -> server  message
  ACK      server -> client  "DATA #seq arrived" (stops DATA retransmission)
  ECHO     server -> client  echo reply for message #seq
  ECHO_ACK client -> server  "ECHO #seq arrived" (stops ECHO retransmission)
"""

import struct
import zlib

DATA = 0
ACK = 1
ECHO = 2
ECHO_ACK = 3

HEADER = struct.Struct('!BII')  # type, session id, sequence number
CRC = struct.Struct('!I')


def make_packet(ptype, session, seq, payload=b''):
    body = HEADER.pack(ptype, session, seq) + payload
    return body + CRC.pack(zlib.crc32(body) & 0xFFFFFFFF)


def parse_packet(data):
    """Return (ptype, session, seq, payload), or None if invalid/corrupted."""
    if len(data) < HEADER.size + CRC.size:
        return None
    body, crc = data[:-CRC.size], data[-CRC.size:]
    if CRC.unpack(crc)[0] != (zlib.crc32(body) & 0xFFFFFFFF):
        return None
    ptype, session, seq = HEADER.unpack(body[:HEADER.size])
    if ptype not in (DATA, ACK, ECHO, ECHO_ACK):
        return None
    return ptype, session, seq, body[HEADER.size:]


if __name__ == '__main__':
    text = input("Enter a message: ")
    pkt = make_packet(DATA, 1, 0, text.encode('utf-8'))
    print("Packet bytes:", pkt)
    print("Parsed intact:   ", parse_packet(pkt))
    damaged = bytearray(pkt)
    damaged[len(damaged) // 2] ^= 0xFF
    print("Parsed corrupted:", parse_packet(bytes(damaged)))
