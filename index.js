import {
  combineLatest,
  concatMap,
  delay,
  map,
  mergeMap,
  of,
  switchMap,
  take,
  timer,
  forkJoin,
  from,
  tap,
  Subject,
  BehaviorSubject,
} from "rxjs";

// const source$ = of("hallo", "dunia", "RxJS");
// //pertama menampilkan aliran
// source$.subscribe({
//   next: (value) => console.log(value),
//   complete: () => console.log("selesai"),
// });
//
// //map
// const numbers$ = of(1, 2, 3, 4, 5);
// numbers$.pipe(map((x) => x * 2)).subscribe({
//   next: (value) => console.log("Hasil", value),
//   complete: () => console.log("selesai"),
// });
//
// //concatmap/ = menunggu dan satu persatu
// //cocok jika ada pembatasan API dan harus memanggil satu persatu
// //atau untuk mengupload gambar satu per satu
// of(1, 2, 3)
//   .pipe(concatMap((x) => of(`Hasil ${x}`).pipe(delay(1000))))
//   .subscribe(console.log);
//

//contoh lain
// function simulateApiCall(id) {
//   return of({ id, name: `User ${id}` }).pipe(delay(500 * id));
// }
//
// const userIds$ = of(3, 2, 1);
// userIds$
//   .pipe(concatMap((id) => simulateApiCall(id)))
//   .subscribe((profile) => console.log(profile));
//
// //mergeMap = paralel, urutan tidak penting
// const userIds = [1, 2, 3];
// of(...userIds)
//   .pipe(
//     mergeMap((id) => of(`User MergeMap ${id}`).pipe(delay(1000 - id * 200))),
//   )
//   .subscribe(console.log);
//
// // //contoh lain mergeMap
// const userIds2$ = of(3, 2, 1);
// userIds2$
//   .pipe(mergeMap((id) => simulateApiCall(id)))
//   .subscribe((profile) => console.log(profile));

//forkjoin : paralel dan menunggu ketiganya selesai dan hasilnya digabung
// const userIds3 = [3, 2, 1];
// forkJoin(userIds3.map((id) => simulateApiCall(id))).subscribe((profiles) =>
//   console.log(profiles),
// );

// //switchmap : jika nilai baru datang sebelum observable selesai, maka observable sebelumnya dibatalkan
// const userInput$ = of("r", "rx", "rxjs");
//
// userInput$
//   .pipe(
//     switchMap((query) => timer(500).pipe(map(() => `Hasil untuk:"${query}"`))),
//   )
//   .subscribe(console.log);
//
// //contoh combinelatest : harga dan jumlah saling berkaitan
// //subscibe akan jalan berkali-kali jika nilai harga/jumlah berubah
// const harga$ = new Subject();
// const jumlah$ = new Subject();
//
// const total$ = combineLatest([harga$, jumlah$]).pipe(map(([h, j]) => h * j));
// total$.subscribe({
//   next: (value) => console.log("Hasil", value),
//   complete: () => console.log("selesai"),
// });
//
// console.log("-------------------------------------------------------");
// harga$.next(1000);
// jumlah$.next(2);
// jumlah$.next(5);
// harga$.next(2000);
// console.log("-------------------------------------------------------");
//
// of(1, 2, 3, 4, 5)
//   .pipe(take(3))
//   .subscribe({
//     next: (x) => console.log(x), // 1, 2, 3
//     complete: () => console.log("done"),
//   });
//
// const news$ = new Subject();
//
// news$.subscribe((val) => console.log("Subscriber 1:", val));
//
// news$.next("Berita 1");
// news$.next("Berita 2");
//
// // Subscriber baru datang LAMBAT
// news$.subscribe((val) => console.log("Subscriber 2:", val)); // ❌ Tidak dapat "Berita 1" & "Berita 2"
//
// news$.next("Berita 3");

//menggunakan promiseAll
// async function minumKopi() {
//   console.log("mulai minum kopi");
//   await new Promise((resolve) => setTimeout(resolve, 1000)); // tunggu 1 detik
//   console.log("selesai minum kopi");
// }
//
// async function nontonFilm() {
//   console.log("mulai Nonton Film");
//   await new Promise((resolve) => setTimeout(resolve, 3000)); // tunggu 3 detik
//   console.log("selesai Nonton Film");
// }
//
// async function bacaBuku() {
//   console.log("mulai baca buku");
//   await new Promise((resolve) => setTimeout(resolve, 4000)); // tunggu 4 detik
//   console.log("selesai baca buku");
// }
// ini jika mengantri
// async function jalankan() {
//   await bacaBuku();
//   await nontonFilm();
//   await minumKopi();
// }
// jalankan();

// //jika menggunkaan promiseAll : maka minumKopi selesai duluan
// console.log("=== Memulai semua query ===\n");
//
// await Promise.all([
//   bacaBuku(), // dipanggil paling duluan
//   nontonFilm(),
//   minumKopi(), // dipanggil paling akhir
// ]);
//
// console.log("\n=== Semua query selesai ===");

//menggunkan rxjs
// function bacaBuku() {
//   console.log("mulai baca buku (4 detik)");
//   return timer(4000).pipe(tap(() => console.log("selesai baca buku")));
// }
//
// function nontonFilm() {
//   console.log("mulai Nonton Film (3 detik)");
//   return timer(3000).pipe(tap(() => console.log("selesai Nonton Film")));
// }
//
// function minumKopi() {
//   console.log("mulai minum kopi (1 detik)");
//   return timer(1000).pipe(tap(() => console.log("selesai minum kopi")));
// }
//
// // Mulai semua aktivitas secara paralel
// const aktivitas = [bacaBuku, nontonFilm, minumKopi]; // urutan di array tidak masalah
//
// from(aktivitas)
//   .pipe(
//     concatMap((fn) => fn()), // jalankan semua paralel
//   )
//   .subscribe({
//     complete: () => console.log("Semua selesai!"),
//   });

//contoh menggunkaan rxjs untuk fecth data
// import { catchError } from "rxjs/operators";
//
// function bacaBuku() {
//   console.log("mulai query baca buku");
//
//   return from(fetch("https://httpbin.org/delay/4")).pipe(
//     tap(() => console.log("selesai baca buku")),
//     catchError((error) => {
//       console.error("Terjadi kesalahan saat membaca buku:", error);
//       throw error;
//     }),
//   ); // Tidak perlu tap lagi karena kita ingin mengembalikan response
// }
//
// // Contoh penggunaan
// bacaBuku().subscribe({
//   next: (response) => {
//     console.log("Status:", response.status);
//   },
//   error: (err) => {
//     console.error("Error handled outside:", err);
//   },
// });

// //contoh async dengan rxjs
// function bacaBuku() {
//   console.log("mulai baca buku (fetch ke /delay/4)");
//   return from(
//     fetch("https://httpbin.org/delay/4").then((res) => res.json()),
//   ).pipe(
//     tap(() => console.log("selesai baca buku")),
//     map((data) => ({ activity: "baca buku", data })),
//   );
// }
//
// function nontonFilm() {
//   console.log("mulai Nonton Film (fetch ke /delay/3)");
//   return from(
//     fetch("https://httpbin.org/delay/3").then((res) => res.json()),
//   ).pipe(
//     tap(() => console.log("selesai Nonton Film")),
//     map((data) => ({ activity: "nonton film", data })),
//   );
// }
//
// function minumKopi() {
//   console.log("mulai minum kopi (fetch ke /delay/1)");
//   return from(
//     fetch("https://httpbin.org/delay/1").then((res) => res.json()),
//   ).pipe(
//     tap(() => console.log("selesai minum kopi")),
//     map((data) => ({ activity: "minum kopi", data })),
//   );
// }
//
// // Daftar aktivitas
// const aktivitas = [bacaBuku, nontonFilm, minumKopi];
//
// // Jalankan semua secara paralel menggunakan mergeMap
// from(aktivitas)
//   .pipe(
//     mergeMap((fn) => fn()), // Jalankan semua paralel
//   )
//   .subscribe({
//     next: (result) => {
//       console.log(`${result.activity} selesai, data:`, result.data.url);
//     },
//     complete: () => {
//       console.log("Semua aktivitas selesai!");
//     },
//   });
//SUBJECT
//
// const subject = new Subject();
//
// subject.subscribe({
//   next: (v) => console.log("Observer A" + v),
// });
//
// subject.next(1);
// subject.next(2);
//
// subject.subscribe({
//   next: (v) => console.log("Observer B" + v),
// });
//
// subject.next(3);

//beharviour subhect : subject baru yang subscribe belakangan mendapatkan
//nilai yang terakhir dengan kata lain subscriber baru harus tahu kondisi terakhir
const subject = new BehaviorSubject(0);

subject.subscribe({
  next: (v) => console.log("Observer A" + v),
});

subject.next(1);
subject.next(2);

subject.subscribe({
  next: (v) => console.log("Observer B" + v),
});

//subject.next(3);

import { ReplaySubject } from "rxjs";

const replaySubject = new ReplaySubject(2); // Simpan 2 nilai terakhir

replaySubject.next(1);
replaySubject.next(2);
replaySubject.next(3);

console.log("Subscribe sekarang:");
replaySubject.subscribe((value) => {
  console.log("Subscriber 1:", value);
});

// Output:
// Subscriber 1: 2
// Subscriber 1: 3
// (langsung dapat 2 nilai terakhir)

replaySubject.next(4); // Subscriber 1: 4
