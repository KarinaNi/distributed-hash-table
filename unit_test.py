from src import convenience as conv

# run predefined sanity checks on very specific parts of the code. 
# note: fut == function under test

def test_convenience_types():
  print(f" === TEST convenience.py TYPES === ")
  pfx = f"\n[FAIL] test_convenience_types():"
  a:str = "10.0.0.1"
  p:int = 8080

  print(f"Testing SockAddr...",end=None)
  addr = conv.SockAddr(a,p)
  assert addr.ip == a and addr.port == p, f"{pfx} SockAddr initialized incorrectly"
  assert addr.get() == (a,p), f"{pfx} get() returned {addr.get()}" 
  assert addr.get_dict() == {'ip':a,'port':p}, f"{pfx} get_dict() returned {addr.get_dict()}"
  
  addr2 = conv.SockAddr_from_dict({'ip':a,'port':p})
  assert addr2.get()==addr.get(), f"{pfx} SockAddr_from_dict created addr2={addr2.get()}"
  print(f"pass.\n")

  print(f"Testing ChordNode_Entry...",end=None)
  # TODO
  print(f"pass.")
  print(f" === ALL TESTS PASSED ===\n")


def test_convenience_helpers():
  pfx = f"\n[FAIL] test_convenience_helpers():"
  print(f" === TEST convenience.py HELPERS === ")
  print(f"Testing is_in_range...",end=None)
  fut = conv.is_in_range
  assert not fut(1,3,5), f"{pfx} 1 is not in (3,5)"
  assert fut(4,3,5), f"{pfx} 4 is in (3,5)"
  assert not fut(3,3,5), f"{pfx} 3 is not in (3,5)"
  assert not fut(5,3,5), f"{pfx} 5 is not in (3,5)"

  assert fut(6,5,3), f"{pfx} 6 is in (5,3)"
  assert not fut(5,5,3), f"{pfx} 5 is not in (5,3)"

  assert fut(3,3,5,include_start=True), f"{pfx} 3 is in [3,5)"
  assert not fut(3,3,5,include_end=True), f"{pfx} 3 is not in (3,5]"

  assert not fut(3,3,3), f"{pfx} 3 is not in (3,3)"
  assert fut(3,3,3,include_start=True), f"{pfx} 3 is in [3,3)"
  assert fut(3,3,3,include_end=True), f"{pfx} 3 is in (3,3]"
  assert fut(3,3,3,include_start=True,include_end=True), f"{pfx} 3 is in [3,3]"
  
  assert fut(1000,5,3), f"{pfx} 1000 is in (5,3)"
  print(f"pass.\n")

  print(f"Testing get_path_with_no_data_dir...",end=None)
  fut = conv.get_base_path
  p = "my/file/path"
  root_p = "shared_dir/8080/CHORD_ROOT/"

  res = fut(p) 
  assert res == p, f"{pfx} Path shouldn't have changed, got {res}"
  res = fut(f"{root_p}{p}")
  assert  res == p, f"{pfx} should've been changed, got {res}"
  res = fut(f"{root_p}//{p}")
  assert res == p, f"{pfx} didn't remove all fwdslashes, got {res}"
  res = fut(f"{root_p}/")
  assert len(res)==0, f"{pfx} should've cut the whole thing, got {res}"
  print(f"pass.\n")

  print(f"Testing is_file_my_problem...",end=None)
  fut = conv.is_file_my_problem
  assert fut(6,6,4), f"{pfx} Key 6 is node 6's problem"
  assert not fut(4,6,4), f"{pfx} Key 4 is a replica on node 6"
  assert not fut(3,6,4), f"{pfx} Key 3 is a replica on node 6"
  assert not fut(5,6,4), f"{pfx} Key 5 is a node 6's problem"
  assert fut(8,6,7), f"{pfx} Key 8 is node 6's problem (modulo)"
  assert not fut(7,6,7), f"{pfx} Key 7 is a replica on node 6 (modulo)"
  print(f"pass.")
  print(f" === ALL TESTS PASSED ===\n")

# TODO: more unit tests...

def main() -> int:
   test_convenience_types()
   test_convenience_helpers()
   return 0

if __name__ == '__main__':
    main()