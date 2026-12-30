from harness import make_case, cmd, unordered, shape, member_of, raw_bulk, picks

FAMILY = "module"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def build():
    cases = []

    cases.append(C("module-introspection", "module|list", [
        cmd("MODULE", "LIST"),
        cmd("MODULE", "HELP"),
        cmd("MODULE", "LOAD", "/nonexistent/pulse-compat-no-such-module.so"),
        cmd("MODULE", "BOGUS"),
        cmd("MODULE"),
        cmd("MODULE", "UNLOAD", "nosuchmodule"),
        cmd("MODULE", "LOAD"),
    ]))

    return cases
