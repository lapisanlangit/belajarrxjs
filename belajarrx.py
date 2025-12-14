from rx import of, operators as ops
from rx.operators import map  # <-- import langsung map


of("hallo", "dunia", "keren").subscribe(
    on_next=lambda nilai: print("Diterima ", nilai),
    on_error=lambda err: print("Error ", err)
)

source = of("satu", "dua", "tiga")
source.subscribe(lambda value: print("Receive {0}".format(value)))

composed = source.pipe(ops.map(lambda s: len(s)),
                       ops.filter(lambda i: i >= 4))

composed.subscribe(lambda value: print("Hitung Len {0}".format(value)))


of(1, 2, 3, 4).pipe(map(lambda x: x*2)
                    ).subscribe(on_next=lambda nilai: print("Hasil ", nilai))


# def simulate_api_call(user_id):
#     user_data = {"id": user_id, "name": f"User {user_id}"}
#     return of(user_data).pipe(ops.delay(0.5 * user_id))
#
#
# user_ids = of(3, 2, 1)
# user_ids.pipe(ops.flat_map(lambda id: simulate_api_call(id), max_concurrent=1)).subscribe(
#     on_next=lambda profile: print(profile))
