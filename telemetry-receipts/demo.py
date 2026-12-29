"""Model a dropped acknowledgment followed by a receiver restart."""
from pathlib import Path
from tempfile import TemporaryDirectory
from receipts import Receiver, Rejected


def main():
    with TemporaryDirectory() as folder:
        path = Path(folder) / 'lab.sqlite'
        first = Receiver(path).accept('sensor-a', 1, 20125)
        print('Committed, acknowledgment lost', first)
        restarted = Receiver(path)
        for seq, temp in [(1, 20125), (1, 30000), (3, 21000), (2, 21000), (1, 20125)]:
            try:
                print('Acknowledged', restarted.accept('sensor-a', seq, temp))
            except Rejected as error:
                print('Rejected', seq, str(error))


if __name__ == '__main__':
    main()
