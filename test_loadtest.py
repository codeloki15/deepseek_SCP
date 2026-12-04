from loadtest import check


def test_what_came_out_is_matched_to_what_went_in():
    sends = [(1, "a", "b", 0.0, 1, 200, "u1"), (2, "a", "c", 0.0, 1, 200, "u2"), (3, "b", "c", 0.0, 1, 200, "u3"),
             (4, "c", "a", 0.0, 1, 200, "u4"), (5, "b", "a", 0.0, 1, 429, "")]  # the 429 was never accepted: not lost
    got = [["b", "u1", "m1", 1.0], ["b", "u1", "m1", 1.5],  # u1 twice
           ["b", "u2", "m2", 2.0],  # u2 went to c: the wrong app, and at b it came after u1, queued later: out of order
           ["c", "u3", "m3", 1.0]]  # u4 never came: lost
    r = check(sends, got, {"u1": 2, "u2": 1, "u3": 3, "u4": 4})
    assert (r["accepted"], r["delivered"], r["lost"], r["twice"], r["wrong app"], r["out of order"]) == (4, 3, 1, 1, 1, 1)
    assert r["e2e"] == {"u1": 1000.0, "u2": 2000.0, "u3": 1000.0}
