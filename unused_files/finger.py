
def get_ftable_entry(nodeid:int, i:int) -> int:
  return nodeid + pow(2, i)

def get_ftable(nodeid:int, m:int) -> list[int]:
  nentries = pow(2, m)
  f_table:list[int] = []
  f_table.append(-1)

  for i in range(1, nentries):  # predecessor is -1
    f_table.append(get_ftable_entry(nodeid, i-1))
  return f_table