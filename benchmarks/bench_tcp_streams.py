"""Run one numeric TCP loopback trial: python bench_tcp_streams.py trio 600."""
import argparse
import importlib
import json
import math
import time


async def exact(stream, size):
    data = bytearray()
    while len(data) < size:
        chunk = await stream.receive_some(size - len(data))
        if not chunk:
            raise EOFError
        data.extend(chunk)
    return data


async def trial(api, count):
    payload = bytes(range(64))
    listener, = await api.open_tcp_listeners(0, host="127.0.0.1")
    port = listener.socket.getsockname()[1]
    clients = []
    results = {}

    def measure(start, cpu, latencies):
        wall = time.perf_counter() - start
        used = time.process_time() - cpu
        ordered = sorted(latencies)
        return dict(count=len(ordered), wall_s=wall, cpu_s=used,
                    occupancy=100 * used / wall, per_second=len(ordered) / wall,
                    cpu_us=used * 1e6 / len(ordered),
                    **{f"p{q}_ms": ordered[math.ceil(len(ordered)*q/100)-1]*1000
                       for q in (50, 95, 99)})

    async def echo(stream):
        async with stream:
            while chunk := await stream.receive_some(64):
                await stream.send_all(chunk)

    async def exchange(client):
        await client.send_all(payload)
        if await exact(client, len(payload)) != payload:
            raise ValueError("echo mismatch")

    async with listener, api.open_nursery() as nursery:
        try:
            times = []
            start, cpu = time.perf_counter(), time.process_time()
            for _ in range(count):
                before = time.perf_counter()
                clients.append(await api.open_tcp_stream("127.0.0.1", port))
                peer = await listener.accept()
                times.append(time.perf_counter() - before)
                nursery.start_soon(echo, peer)
            results["setup"] = measure(start, cpu, times)
            for client in clients:
                await exchange(client)

            times = []
            start, cpu = time.perf_counter(), time.process_time()
            origin = api.current_time()
            for i in range(200):
                due = origin + (i+1)*0.005
                await api.sleep_until(due)
                await exchange(clients[0])
                times.append(api.current_time()-due)
            results["sparse"] = measure(start, cpu, times)

            times = []
            async def busy(client):
                for _ in range(max(12, 1200 // count)):
                    before = time.perf_counter()
                    await exchange(client)
                    times.append(time.perf_counter()-before)
            start, cpu = time.perf_counter(), time.process_time()
            async with api.open_nursery() as workers:
                for client in clients:
                    workers.start_soon(busy, client)
            results["dense"] = measure(start, cpu, times)
        finally:
            for client in clients:
                await client.aclose()
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("runtime", choices=("trio", "trior"))
    parser.add_argument("connections", type=int, choices=(1, 64, 600))
    args = parser.parse_args()
    api = importlib.import_module(args.runtime)
    print(json.dumps(dict(runtime=args.runtime, connections=args.connections,
                          phases=api.run(trial, api, args.connections))))
