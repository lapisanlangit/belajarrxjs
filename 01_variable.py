import asyncio
import matematika
from matematika import tambah
x = 5
y = 3
print(x+y)

hasil = tambah(10, 2)
print(hasil)
x = 5
if x > 10:
    print("x lebih besar dari 10")
else:
    print("x lebih kecil dari 10")


for x in range(5):
    print(x)


def tambah(x, y):
    return x+y


hasil = tambah(5, 3)
print(hasil)

buah = ["apel", "pisang", "jeruk"]
print(buah[1])
buah.append("durian")
print(buah)

mahasiswa = {"nama": "umar", "umur": 10}
print(mahasiswa["nama"])
mahasiswa["alamat"] = "Jl Sudirman"
print(mahasiswa)
hasil = matematika.tambah(1, 2)
print(hasil)


x = 5
if x > 5:
    print("x lebih besar dari 10")
elif x == 5:
    print("x sama dengan 5")
else:
    print("x lebih kecil dari 5")

for x in buah:
    print(x)

x = 0
while x < 5:
    print(x)
    x += 1


def kurang(x, y): return x-y


hasil = kurang(5, 4)
print(hasil)

try:
    x = 5/0
except ZeroDivisionError:
    print("tidak dapat dibagi nol")

try:
    daftar = [1, 2, 3]
    print(daftar[5])
except Exception as e:
    print(e)


def bagi(x, y):
    if y == 0:
        raise ZeroDivisionError("tidak dapat dibagi denan nol")
    return x/y


try:
    hasil = bagi(5, 0)
except Exception as e:
    print(e)


try:
    x = 5/0
except Exception as e:
    print('kesalahan terjadi pada {e}')


async def salam():
    print("Hallo")
    await asyncio.sleep(2)
    print("selamat datang")


async def main():
    await salam()


asyncio.run(main())


async def tugas(nama, detik):
    print(f"{nama} mulai")
    await asyncio.sleep(detik)
    print(f"{nama} selesai setelah {detik} detik")


async def main():
    await asyncio.gather(
        tugas("Download file A", 3),
        tugas("Download file B", 2),
        tugas("Download file C", 4),
    )

asyncio.run(main())


async def minum_kopi():
    print("minum kopi mulai")
    await asyncio.sleep(2)
    print("minum kopi selesai")


async def nonton_film():
    print("nonton film mulai")
    await asyncio.sleep(3)
    print("nonton film  selesai")


async def baca_buku():
    print("baca buku mulai")
    await asyncio.sleep(4)
    print("baca buku selesai")


async def main():
    await asyncio.gather(baca_buku(), nonton_film(), minum_kopi())

asyncio.run(main())
