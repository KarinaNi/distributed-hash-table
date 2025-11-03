
M_DEFAULT = 160

def space(m: int = M_DEFAULT) -> int:
    return 1 << m  # 2**m

def add_mod(x: int, delta: int, m: int = M_DEFAULT) -> int:
    return (x + delta) % space(m)

def in_open(x: int, a: int, b: int, m: int = M_DEFAULT) -> bool:
    """x ∈ (a, b) on a modulo-2^m ring."""
    if a < b:
        return a < x < b
    if a > b:                  # wrap-around
        return x > a or x < b
    return False               

def in_open_closed(x: int, a: int, b: int, m: int = M_DEFAULT) -> bool:
    """x ∈ (a, b] on the ring."""
    if a < b:
        return a < x <= b
    if a > b:                  
        return x > a or x <= b
    return True               
