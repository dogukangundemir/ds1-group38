"""Console client for sellers and bidders.

Usage:
    python -m bidnet.console ada
    python -m bidnet.console ada --server 192.168.1.5:54321   # if broadcasts do not work
"""

import argparse
import shlex
import time

from bidnet.client import AuctionClient

HELP = """\
list                              show all auctions
create <item> <price> <seconds>   start an auction, e.g. create "old lamp" 10 60
bid <auction> <amount>            place a bid, e.g. bid 1 25
help                              show this text
quit                              leave"""


def run_command(client, line):
    """Carry out one line of input and return the text to show."""
    try:
        command, *args = shlex.split(line)
        if command == "list" and not args:
            return format_auctions(client.auctions)
        if command == "create":
            item, price, seconds = args
            answer = client.create(item, int(price), int(seconds))
            return result_text(answer, "auction {auction_id} created")
        if command == "bid":
            auction_id, amount = args
            answer = client.bid(int(auction_id), int(amount))
            return result_text(answer, "bid accepted")
    except ValueError:  # wrong number of arguments, not a number or an open quote
        return f"wrong input, try:\n{HELP}"
    return HELP if command == "help" else f"unknown command, try:\n{HELP}"


def result_text(answer, text):
    return text.format(**answer) if answer["ok"] else f"rejected: {answer['error']}"


def format_auctions(auctions):
    if not auctions:
        return "no auctions yet"
    lines = []
    for auction in list(auctions.values()):
        if auction["bidder"] is None:
            price = f"no bids, starts at {auction['start_price']}"
        else:
            price = f"{auction['highest_bid']} by {auction['bidder']}"
        seconds = max(0, round(auction["ends_at"] - time.monotonic()))
        state = f"{seconds} s left" if auction["is_open"] else "closed"
        lines.append(f"{auction['id']}: {auction['item']}, {price}, {state}")
    return "\n".join(lines)


def parse_address(text):
    ip, _, port = text.rpartition(":")
    if not ip:
        raise argparse.ArgumentTypeError("use ip:port")
    return ip, int(port)


def main():
    parser = argparse.ArgumentParser(description="BidNet console client")
    parser.add_argument("name", help="name the others see")
    parser.add_argument("--server", action="append", default=[], type=parse_address,
                        metavar="IP:PORT", help="address of any server, can be repeated")
    args = parser.parse_args()

    client = AuctionClient(args.name, args.server, on_event=lambda text: print(f"* {text}"))
    client.start()
    print(HELP)
    try:
        while (line := input().strip()) != "quit":
            if line:
                print(run_command(client, line))
    except (EOFError, KeyboardInterrupt):
        pass
    client.stop()


if __name__ == "__main__":
    main()
