def converts(events):
    last = None
    viewed = added = False
    for minute, seq, action in sorted(set(events)):
        if last is None or minute-last > 30:
            viewed = added = False
        last = minute
        if action == "view": viewed = True
        if action == "add" and viewed: added = True
        if action == "pay" and added: return True
    return False

v, a = (0,1,"view"), (5,3,"add")
assert converts([(35,4,"pay"),a,v,a])
assert not converts([v,a,(36,4,"pay")])
assert not converts([v,a,(5,2,"pay")])
print("Only the 30-minute case converted.")
