#!/usr/bin/env python3
"""Differential test: run Lua snippets in the reference Redis 8 EVAL and in Pulse's Lua CLI.

Every snippet is loaded as a chunk named user_script, called under pcall, and its
results are serialized identically on both sides.  Requires $REDIS8/redis-server
and the `blood` compiler (used to build tools/lua_cli).
"""
import os, random, shutil, socket, subprocess, sys, tempfile, time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

WRAP_PRE = '''if cjson then
  cjson.encode_max_depth(1000); cjson.decode_max_depth(1000)
  cjson.encode_sparse_array(false); cjson.encode_number_precision(14)
  cjson.encode_keep_buffer(true); cjson.encode_invalid_numbers(false)
  cjson.decode_invalid_numbers(true); cjson.decode_array_with_array_mt(false)
end
local function __pack(...)
  local t = { n = select('#', ...) }
  for i = 1, t.n do t[i] = select(i, ...) end
  return t
end
local __chunk, __lerr = loadstring([====['''
WRAP_MID = ''']====], "user_script")
if not __chunk then return "SYNTAX|" .. tostring(__lerr) end
local __ok, __a = pcall(function() return __pack(__chunk()) end)
if not __ok then return "ERR|" .. tostring(__a) end
local __parts = {}
for __i = 1, __a.n do
  local __v = __a[__i]
  local __t = type(__v)
  if __t == "string" then __parts[#__parts+1] = "s:" .. __v
  elseif __t == "number" then __parts[#__parts+1] = "n:" .. tostring(__v)
  elseif __t == "boolean" then __parts[#__parts+1] = "b:" .. tostring(__v)
  elseif __t == "nil" then __parts[#__parts+1] = "nil"
  else __parts[#__parts+1] = "t:" .. __t .. ":" .. tostring(__v) end
end
return "OK|" .. table.concat(__parts, "\\31")
'''

def wrap(snippet):
    return WRAP_PRE + snippet + WRAP_MID

class Resp:
    def __init__(self, sock):
        self.s = sock
    def read(self):
        f = self.s.makefile('rb')
        return self._rd(f)
    def _rd(self, f):
        line = f.readline()
        if not line:
            raise EOFError()
        t, rest = line[:1], line[1:-2]
        if t == b'+': return ('+', rest.decode('utf-8', 'replace'))
        if t == b'-': return ('-', rest.decode('utf-8', 'replace').encode())
        if t == b':': return (':', int(rest))
        if t == b'$':
            n = int(rest)
            if n < 0: return ('$', None)
            return ('$', f.read(n + 2)[:-2])
        if t == b'*':
            n = int(rest)
            if n < 0: return ('*', None)
            return ('*', [self._rd(f) for _ in range(n)])
        return ('?', line)

def eval_ref(port, script):
    s = socket.create_connection(('127.0.0.1', port))
    args = [b'EVAL', script.encode('utf-8'), b'0']
    out = b'*%d\r\n' % len(args)
    for p in args:
        out += b'$%d\r\n' % len(p) + p + b'\r\n'
    s.sendall(out)
    r = Resp(s).read()
    s.close()
    return r

def snippets():
    S = []
    def add(x):
        if isinstance(x, (list, tuple)):
            S.extend(x)
        else:
            S.append(x)

    # literals, numbers, strings
    add([
        'return nil', 'return true', 'return false', 'return 0', 'return -0.0',
        'return 1.5', 'return 1e3', 'return 1e-3', 'return .5', 'return 1.',
        'return 0x10', 'return 0xff', 'return 1/3', 'return 1/0', 'return -1/0', 'return 0/0',
        'return 1e14', 'return 1e15', 'return 1e13', 'return 123456789012345',
        'return "a\\nb\\tc\\\\d\\"e"', 'return "\\65\\066\\x"', 'return "\\0"',
        'return [[hello]]', 'return [[line1\nline2]]',
        'return "' + 'x' * 200 + '"',
        'return 2^10', 'return 2^-2', 'return (-2)^2', 'return -2^2',
        'return 7 % 3', 'return -7 % 3', 'return 7 % -3', 'return 1 % 0',
        'return 5/2', 'return 5//2 ~= nil',
    ])
    # arithmetic and coercion
    add([
        'return "10" + 5', 'return "3.5" * 2', 'return "0x10" + 1', 'return 10 .. 20',
        'return "a" .. "b"', 'return 1 .. 2 .. 3', 'return #"hello"', 'return #""',
        'local ok,e=pcall(function() return "a"+1 end) return e',
        'local ok,e=pcall(function() return {}..1 end) return e',
        'local ok,e=pcall(function() return nil+1 end) return e',
        'local ok,e=pcall(function() return 1<"2" end) return e',
        'return "abc" < "abd"', 'return "abc" <= "abc"', 'return "Z" < "a"',
        'return not nil, not false, not 0, not ""',
        'return 1 == 1.0, 0 == -0.0, "1" == 1, nil == false',
    ])
    # control flow
    add([
        'if true then return 1 else return 2 end',
        'if false then return 1 elseif true then return 2 else return 3 end',
        'local x=0 while x<10 do x=x+1 end return x',
        'local x=0 while true do x=x+1 if x==5 then break end end return x',
        'local x=0 repeat x=x+1 until x>=3 return x',
        'local s=0 for i=1,10 do s=s+i end return s',
        'local s=0 for i=10,1,-2 do s=s+i end return s',
        'local s=0 for i=1,0 do s=s+1 end return s',
        'local t={0} for i=3,0,-1 do t[#t+1]=i end return table.concat(t,",")',
        'local s=0 for i=1,10 do if i%2==0 then s=s+i end end return s',
        'local function f(n) if n<=1 then return 1 end return n*f(n-1) end return f(10)',
        'local function f(...) return select("#",...) end return f(1,nil,3,nil)',
        'local function f(a,b,c) return tostring(a)..tostring(b)..tostring(c) end return f(1)',
        'local function f(...) local a,b=... return a+b end return f(3,4,5)',
        'local function f(a,...) return a + select("#",...) end return f(10,1,2,3)',
        'local function f(...) return ... end return f(1,2,3)',
        'local function f() return 1,2,3 end local a,b,c=f() return a+b+c',
        'local function f() return 1,2 end return (f())',
        'local function f() return 1,2 end local t={f()} return #t',
        'local function f() return 1,2 end local t={0,f()} return #t',
        'local function f() return 1,2 end local t={f(),0} return #t',
        'local function f() return 1,2 end local t={f(),f()} return #t',
        'local a,b = 1,2 a,b=b,a return a*10+b',
        'local a,b,c = 1 return tostring(a)..tostring(b)..tostring(c)',
        'local a,b = 1,2,3 return a+b',
        'local t={} t.x=1 t["y"]=2 return t.x+t.y',
        'local i=0 local t={10,20,30} t[i+1]=t[i+1]+1 return t[1]',
        'for i,v in ipairs({10,20,30}) do return i+v end',
        'local s=0 for k,v in pairs({a=1,b=2,c=3}) do s=s+v end return s',
        'for i,v in function(s,c) if c<2 then return c+1,c*2 end end, nil, 0 do if i==2 then return v end end',
    ])
    # closures and scope
    add([
        'local function mk(x) return function(y) x=x+y return x end end local f=mk(10) return f(1)+f(2)',
        'local fs={} for i=1,4 do fs[i]=function() return i end end return fs[1]+fs[2]+fs[3]+fs[4]',
        'local fs={} local i=0 while i<3 do i=i+1 fs[i]=function() return i end end return fs[1]+fs[2]+fs[3]',
        'local x=1 do local x=2 return x end',
        'local x=1 do local x=2 end return x',
        'local x=1 local function f() x=x+1 return x end return f()+f()',
        'local function outer() local a=1 local function mid() local b=2 local function inner() return a+b end return inner() end return mid() end return outer()',
        'local a=1 someglobal=2 return a',
        'local function f() return _G end return type(f())',
        'local function f() local x end return x',
        'local a,b,c = (function() return 1,2,3 end)() return a+b+c',
    ])
    # tables
    add([
        'local t={} return #t', 'local t={1,2,3} return #t',
        'local t={1,nil,3} return t[1]+t[3]',
        'local t={[1]=10,[2]=20} return t[1]+t[2]',
        'local t={a=1,b=2,["c d"]=3} return t.a+t.b+t["c d"]',
        'local t={} t[1]=1 t[2]=2 t[4]=4 return #t',
        'local t={} t[100]=1 return #t',
        'local t={} for i=1,100 do t[i]=i end return #t',
        'local t={} t[1]=1 t[3]=3 t[2]=2 return #t',
        'local t={1,2,3} t[2]=nil return #t',
        'local t={1,2,3} table.remove(t) return #t',
        'local t={x=1} return t.y==nil and t.missing==nil',
        'local t={} local k={} t[k]=5 return t[k]',
        'local t={} t[1.0]=5 return t[1]',
        'local t={} t[1.5]=5 return t[1]',
        'local t={} local ok,e=pcall(function() t[nil]=1 end) return e',
        'local t={} local ok,e=pcall(function() t[0/0]=1 end) return e',
        'local t={1,2,3} local s=0 for k,v in pairs(t) do s=s+k*v end return s',
        'local t={a=1} local keys={} for k in pairs(t) do keys[#keys+1]=k end return keys[1]',
        'local t={} local n=0 for k,v in pairs(t) do n=n+1 end return n',
        'local t={10,20,30} local s="" for i,v in ipairs(t) do s=s..i..":"..v..";" end return s',
        'local t={[1]=5,[2]=6} return next(t)~=nil',
        'local t={} return next(t)==nil',
        'local t={a=1} local k,v=next(t) return k..v',
        'return type({}) == "table"',
        'local t=setmetatable({},{__index=function(t,k) return "X"..k end}) return t.abc',
        'local base={a=1} local t=setmetatable({},{__index=base}) return t.a',
        'local base={a=1} local t=setmetatable({a=2},{__index=base}) return t.a',
        'local log="" local t=setmetatable({},{__newindex=function(t,k,v) log=k..v rawset(t,k,v) end}) t.x=1 t.x=2 return log..":"..t.x',
        'local t={} local mt={__index={x=5}} setmetatable(t,mt) return t.x',
        'local mt={__call=function(self,x) return self.a+x end} local t=setmetatable({a=10},mt) return t(5)',
        'local mt={__tostring=function(t) return "T!" end} local t=setmetatable({},mt) return tostring(t)',
        'local mt={__add=function(a,b) return a.v+b.v end} local x=setmetatable({v=2},mt) local y=setmetatable({v=3},mt) return x+y',
        'local mt={__sub=function(a,b) return 11 end} return setmetatable({},mt)-1',
        'local mt={__mul=function() return 12 end} return 2*setmetatable({},mt)',
        'local mt={__div=function() return 13 end} return 2/setmetatable({},mt)',
        'local mt={__mod=function() return 14 end} return 2%setmetatable({},mt)',
        'local mt={__pow=function() return 15 end} return 2^setmetatable({},mt)',
        'local mt={__unm=function() return 16 end} return -setmetatable({},mt)',
        'local mt={__concat=function(a,b) return "C" end} return setmetatable({},mt).."x"',
        'local mt={__len=function() return 42 end} return #setmetatable({},mt)',
        'local mt={__eq=function() return true end} local a=setmetatable({},mt) local b=setmetatable({},mt) return a==b',
        'local mt={__eq=function() return true end} local a=setmetatable({},mt) local b=setmetatable({},mt) return a~=b',
        'local mt={__lt=function(a,b) return a.v<b.v end} local a=setmetatable({v=1},mt) local b=setmetatable({v=2},mt) return a<b, b<a',
        'local mt={__le=function(a,b) return a.v<=b.v end} local a=setmetatable({v=1},mt) local b=setmetatable({v=2},mt) return a<=b, b<=a',
        'local mt={__lt=function(a,b) return a.v<b.v end} local a=setmetatable({v=1},mt) local b=setmetatable({v=2},mt) return a<=b',
        'local mt={__metatable="locked"} local t=setmetatable({},mt) return getmetatable(t)',
        'local mt={__metatable="locked"} local t=setmetatable({},mt) local ok,e=pcall(setmetatable,t,{}) return tostring(ok)..":"..e',
        'local t=setmetatable({}, {}) return type(getmetatable(t))',
        'return getmetatable({})==nil',
        'local ok,e=pcall(function() local t=setmetatable({},1) end) return e',
    ])
    # base library
    add([
        'return type(nil),type(true),type(1),type("x"),type({}),type(function() end)',
        'return tostring(nil),tostring(true),tostring(123),tostring("abc")',
        'return tonumber("123"),tonumber(" 12.5 "),tonumber("0x10"),tonumber("abc")',
        'return tonumber("ff",16),tonumber("101",2),tonumber("z",36),tonumber("2",2)',
        'return select("#",1,2,nil), select(2,"a","b","c"), select(-1,"a","b","c")',
        'local ok,e=pcall(select,0,1) return e',
        'return assert(5, "no")',
        'local ok,e=pcall(function() assert(false,"bad") end) return tostring(ok)..":"..e',
        'local ok,e=pcall(function() assert(false) end) return tostring(ok)..":"..e',
        'local ok,e=pcall(function() error("boom") end) return tostring(ok)..":"..e',
        'local ok,e=pcall(function() error("boom",0) end) return tostring(ok)..":"..e',
        'local ok,e=pcall(function() error({code=5}) end) return tostring(ok)..":"..type(e)..":"..e.code',
        'local ok,e=pcall(function() error(42) end) return tostring(ok)..":"..tostring(e)',
        'local ok,a,b=pcall(function() return 1,2 end) return tostring(ok)..tostring(a)..tostring(b)',
        'local ok,e=xpcall(function() error("x") end, function(m) return "H:"..m end) return tostring(ok)..":"..e',
        'local ok,a=xpcall(function() return 7 end, function(m) return m end) return tostring(ok)..":"..tostring(a)',
        'return type(loadstring("return 1"))',
        'local f,e=loadstring("return 1+2") return f()',
        'local f,e=loadstring("return @") return tostring(f)..":"..tostring(e)',
        'local f=loadstring("local a,b=... return a+b") return f(3,4)',
        'local f=loadstring("return 1") return f()',
        'local f,e=loadstring("return 1 2") return tostring(f)..":"..tostring(e)',
        'return rawequal(1,1),rawequal("a","a"),rawequal({},{})',
        'local t=setmetatable({},{__index=function() return 5 end}) return rawget(t,"a")',
        'local t={} rawset(t,"a",4) return t.a',
        'local t=setmetatable({},{__newindex=function() error("no") end}) rawset(t,"a",4) return t.a',
        'local t={1,2,3} return unpack(t)',
        'local t={1,2,3} return unpack(t,2)',
        'local t={1,2,3} return unpack(t,2,3)',
        'return type(collectgarbage("count"))',
        'return type(gcinfo())',
        'local t={} for i=1,5000 do t[i]={i,i+1} end collectgarbage("collect") return #t',
        'local f,e=load(function() return nil end) return e',
        'local n=0 local f,e=load(function() n=n+1 if n==1 then return "return " elseif n==2 then return "7" end end) return f()',
    ])
    # string library basics
    add([
        'return string.len("abc")', 'return ("abc"):len()', 'return #"abc"',
        'return string.sub("abcdef",2,4)', 'return string.sub("abcdef",-3)', 'return string.sub("abcdef",2,-2)',
        'return string.sub("abcdef",10,20)', 'return string.sub("abcdef",4,2)',
        'return string.upper("aBc1")', 'return string.lower("AbC1")',
        'return string.reverse("abcdef")', 'return string.rep("ab",3)', 'return string.rep("ab",0)',
        'return string.rep("",5)',
        'return string.byte("A")', 'return string.byte("ABC",1,3)', 'return string.byte("ABC",-1)',
        'return string.char(65,66,67)', 'return string.char()',
        'local ok,e=pcall(string.char,256) return e',
        'local ok,e=pcall(function() return string.sub(nil,1) end) return e',
        'return string.format("%d %i %u", 42, -7, 9)',
        'return string.format("%x %X %o", 255, 255, 8)',
        'return string.format("%f %.2f %.0f", 1.5, 3.14159, 2.5)',
        'return string.format("%e", 1234.5)',
        'return string.format("%g %g %g", 1/3, 100000, 1000000)',
        'return string.format("%s %s %s", "a", 12, true)',
        'return string.format("%10s|%-10s|", "ab", "cd")',
        'return string.format("%5d|%-5d|%05d", 42, 42, -7)',
        'return string.format("%+d % d %#x", 5, 5, 255)',
        'return string.format("%q", "a\\nb\\"c\\\\d")',
        'return string.format("%%")',
        'return string.format("%.3s", "abcdef")',
        'local ok,e=pcall(string.format, "%s", {}) return e',
        'local ok,e=pcall(string.format, "%y", 1) return e',
    ])
    # patterns
    add([
        'return string.find("hello world","world")',
        'return string.find("hello world","o",6)',
        'return string.find("hello world","l+")',
        'return string.find("hello world","xyz")',
        'return string.find("a.b","." ,1,true)',
        'return string.find("abc","",1,true)',
        'return string.find("hello","(l+)(o)")',
        'return string.find("abcabc","bc",-4)',
        'return string.match("abc123def","%d+")',
        'return string.match("abc123def","(%a+)(%d+)")',
        'return string.match("abc","()b()")',
        'return string.match("hello","^he")',
        'return string.match("hello","lo$")',
        'return string.match("[a]","%[(%a)%]")',
        'return string.match("a1b2c3","%d")',
        'return string.match("ABCD","%u+")',
        'return string.match("  x  ","^%s*(.-)%s*$")',
        'return string.match("abc","a.-c")',
        'return string.match("abc","a.*c")',
        'return string.match("abc","a?b")',
        'return string.match("aXbXc","%bXX")',
        'return string.match("hello world","%f[%a]%a+")',
        'return string.gsub("hello world","o","0")',
        'return string.gsub("hello","l","L",1)',
        'return string.gsub("abc","(%a)","[%1]")',
        'return string.gsub("abc","%a","%%")',
        'return string.gsub("abc","","-")',
        'return string.gsub("hello","l+",function(s) return #s end)',
        'return string.gsub("a1b2","%d",function(d) return tonumber(d)*2 end)',
        'return string.gsub("a1b2","(%a)(%d)",function(a,b) return b..a end)',
        'return string.gsub("abc","%a",{a="A",b=false})',
        'return string.gsub("abc","%a",function() return nil end)',
        'local t={} for w in string.gmatch("one two  three","%a+") do t[#t+1]=w end return table.concat(t,",")',
        'local t={} for k,v in string.gmatch("a=1,b=2","(%a+)=(%d+)") do t[#t+1]=k..v end return table.concat(t,";")',
        'local f=string.gfind("a,b,c","%a") return f()..f()..f()..tostring(f())',
        'local ok,e=pcall(string.find,"abc","%") return e',
        'local ok,e=pcall(string.find,"abc","[") return e',
        'local ok,e=pcall(string.match,"abc","(a") return e',
        'local ok,e=pcall(string.gsub,"ab","a","%2") return e',
        'return string.gsub("abc","(a)","%1%1")',
        'return string.gsub("abc","a","x",0)',
        'return string.match("abc","%z")',
        'return string.find("a.b","%.")',
        'return string.gsub("a.b","%.","!")',
    ])
    # table library
    add([
        'return table.concat({1,2,3})',
        'return table.concat({1,2,3},",")',
        'return table.concat({1,2,3},"-",2,3)',
        'return table.concat({},",")',
        'local ok,e=pcall(table.concat,{1,{}}) return e',
        'local t={1,2} table.insert(t,3) return table.concat(t,",")',
        'local t={1,2} table.insert(t,1,0) return table.concat(t,",")',
        'local t={1,2} table.insert(t,4,9) return table.concat(t,",")',
        'local t={1,2,3} return table.remove(t)..":"..table.concat(t,",")',
        'local t={1,2,3} return table.remove(t,1)..":"..table.concat(t,",")',
        'local t={} return tostring(table.remove(t))',
        'return table.maxn({1,2,[5]=5,[0]=3})',
        'return table.maxn({a=1})',
        'return table.getn({1,2,3})',
        'local t={} table.foreach({a=1,b=2},function(k,v) if v==2 then t[#t+1]=k end end) return t[1]',
        'local s=0 table.foreachi({10,20,30},function(i,v) s=s+i*v end) return s',
        'local t={3,1,2} table.sort(t) return table.concat(t,",")',
        'local t={3,1,2} table.sort(t,function(a,b) return a>b end) return table.concat(t,",")',
        'local t={"b","a","c"} table.sort(t) return table.concat(t,"")',
        'local t={} for i=1,50 do t[i]=(i*37)%50 end table.sort(t) return t[1]..","..t[50]',
        'local t={1} local ok,e=pcall(table.sort,t,function() return true end) return tostring(ok)',
        'local t={} table.insert(t,"a") table.insert(t,"b") table.insert(t,1,"c") return table.concat(t,"")',
        'local t={1,2,3,4,5} while #t>2 do table.remove(t) end return #t',
    ])
    # math
    add([
        'return math.floor(2.9),math.floor(-2.1),math.ceil(2.1),math.ceil(-2.9)',
        'return math.abs(-3.5),math.abs(3.5)',
        'return math.sqrt(9),math.sqrt(2)',
        'return math.sin(0),math.cos(0),math.tan(0)',
        'return math.asin(0),math.acos(1),math.atan(0),math.atan2(1,1)',
        'return math.exp(0),math.log(1),math.log10(100)',
        'return math.sinh(0),math.cosh(0),math.tanh(0)',
        'return math.deg(math.pi),math.rad(180)',
        'return math.pow(2,8)',
        'return math.fmod(7,3),math.fmod(-7,3),math.mod(7,3)',
        'return math.modf(3.75)',
        'return math.modf(-3.75)',
        'return math.frexp(8)',
        'return math.ldexp(0.5,4)',
        'return math.max(1,5,3),math.min(1,5,-2)',
        'return math.max(-1),math.min(7)',
        'return math.huge > 1e300, -math.huge < -1e300',
        'local ok,e=pcall(function() return math.max() end) return e',
        'return type(math.sqrt("9"))..":"..math.sqrt("9")',
        'local ok,e=pcall(function() return math.sqrt({}) end) return e',
        'return math.floor(1e20)',
    ])
    # bit
    add([
        'return bit.tobit(1),bit.tobit(-1),bit.tobit(0xffffffff),bit.tobit(2^32+1)',
        'return bit.bnot(0),bit.bnot(-1),bit.bnot(1)',
        'return bit.band(0xff,0x0f),bit.bor(0xf0,0x0f),bit.bxor(0xff,0x0f)',
        'return bit.band(0xff,0xf0,0x0f),bit.bor(1,2,4),bit.bxor(1,2,4)',
        'return bit.lshift(1,4),bit.rshift(16,4),bit.arshift(-16,2)',
        'return bit.lshift(1,32),bit.rshift(1,1),bit.arshift(-1,1)',
        'return bit.rol(1,1),bit.ror(1,1)',
        'return bit.bswap(0x12345678)',
        'return bit.tohex(255),bit.tohex(255,4),bit.tohex(255,-4)',
        'return bit.tohex(0x12345678,2)',
        'return bit.tobit(1.9),bit.tobit(-1.9)',
        'local ok,e=pcall(bit.band,"x") return e',
    ])
    # cjson
    add([
        'return cjson.encode(nil),cjson.encode(true),cjson.encode(false)',
        'return cjson.encode(0),cjson.encode(-1),cjson.encode(1.5),cjson.encode(1/3)',
        'return cjson.encode("a\\nb\\t\\"c\\\\d")',
        'return cjson.encode({1,2,3})',
        'return cjson.encode({})',
        'return cjson.encode({a=1,b="x"})',
        'return cjson.encode({[1]="a",x=1})',
        'return cjson.decode("null")==cjson.null',
        'return tostring(cjson.decode("true")),tostring(cjson.decode("false"))',
        'return tostring(cjson.decode("123")),tostring(cjson.decode("-2.5")),tostring(cjson.decode("1e3"))',
        'return cjson.decode(\'"a\\\\u0041\\\\n"\')',
        'local t=cjson.decode("[1,2,3]") return #t..":"..t[1]..t[3]',
        'local t=cjson.decode("{\\"a\\":1,\\"b\\":[2,3]}") return t.a..":"..#t.b',
        'return cjson.encode(cjson.decode(\'{"x":[1,true,null]}\'))',
        'return tostring(cjson.encode(cjson.null))',
        'local r={} for _,s in ipairs({"", "null", "true", "[1,2]", "{\\"a\\":1}", "{", "[1,]", "\\"abc", "nul", "1 2", "01", "--1"}) do local ok,v=pcall(cjson.decode,s) r[#r+1]=tostring(ok)..":"..tostring(v) end return table.concat(r,"|")',
        'return tostring(cjson.encode_max_depth()),tostring(cjson.decode_max_depth()),tostring(cjson.encode_number_precision())',
        'return tostring(cjson.encode_sparse_array()),tostring(cjson.encode_keep_buffer()),tostring(cjson.encode_invalid_numbers()),tostring(cjson.decode_invalid_numbers())',
        'cjson.encode_invalid_numbers(true) return cjson.encode(1/0)..","..cjson.encode(-1/0)..","..cjson.encode(0/0)',
        'local ok,e=pcall(cjson.encode,0/0) return e',
        'local t={} t[1]=1 t[3]=3 return cjson.encode(t)',
        'local t={} t[1]="a" t[2]=nil return cjson.encode(t)',
        'return tostring(cjson.new()==cjson)',
        'return tostring(cjson.encode(string.char(0,1,9,10,13,34,92,127)))',
        'return tostring(cjson.decode("12345678901234567890"))',
        'cjson.decode_invalid_numbers(false) local ok,e=pcall(cjson.decode,"NaN") return tostring(ok)..":"..e',
        'cjson.decode_invalid_numbers(true) return tostring(cjson.decode("NaN"))..":"..tostring(cjson.decode("Infinity"))',
        'local t={} t.a=t local ok,e=pcall(cjson.encode,t) return tostring(ok)..":"..e',
        'local s=string.rep("[",10)..string.rep("]",10) local t=cjson.decode(s) return type(t)',
        'local t=cjson.decode(\'{"a":{"b":{"c":3}}}\') return t.a.b.c',
        'return cjson.encode({[true]=1}) ~= nil',
    ])
    # cmsgpack
    add([
        'local function h(x) local s=cmsgpack.pack(x) local t={} for i=1,#s do t[#t+1]=string.format("%02x",string.byte(s,i)) end return table.concat(t) end return h(nil).." "..h(true).." "..h(false).." "..h(0).." "..h(1).." "..h(-1).." "..h(127).." "..h(128).." "..h(-32).." "..h(-33)',
        'local function h(x) local s=cmsgpack.pack(x) local t={} for i=1,#s do t[#t+1]=string.format("%02x",string.byte(s,i)) end return table.concat(t) end return h(255).." "..h(256).." "..h(65535).." "..h(65536).." "..h(1.5).." "..h(0.1)',
        'local function h(x) local s=cmsgpack.pack(x) local t={} for i=1,#s do t[#t+1]=string.format("%02x",string.byte(s,i)) end return table.concat(t) end return h(-2147483648).." "..h(-2147483649).." "..h(4294967295).." "..h(4294967296)',
        'local function h(x) local s=cmsgpack.pack(x) local t={} for i=1,#s do t[#t+1]=string.format("%02x",string.byte(s,i)) end return table.concat(t) end return h("a").." "..h("").." "..h("hello")',
        'return tostring(cmsgpack.pack("a"):byte(1))',
        'local u=cmsgpack.unpack(cmsgpack.pack({1,2,\"x\"})) return u[1]..u[2]..u[3]',
        'local t=cmsgpack.unpack(cmsgpack.pack({a=1,b="x"})) return t.a..t.b',
        'local t={} for i=1,10 do t[i]=i*i end local u=cmsgpack.unpack(cmsgpack.pack(t)) return u[5]..":"..u[10]',
        'local ok,e=pcall(cmsgpack.unpack,string.char(0xc1)) return tostring(ok)..":"..e',
        'local ok,e=pcall(cmsgpack.unpack,string.char(0x91)) return tostring(ok)..":"..e',
        'local s=cmsgpack.pack(1)..cmsgpack.pack(2)..cmsgpack.pack(3) local a,b=cmsgpack.unpack_one(s) local c,d=cmsgpack.unpack_one(s,b) return a..":"..tostring(c)..":"..d',
        'local s=cmsgpack.pack(1)..cmsgpack.pack(2) local a=cmsgpack.unpack(s) return a',
        'local u=cmsgpack.unpack(cmsgpack.pack(1/3)) return tostring(u)',
        'local u=cmsgpack.unpack(cmsgpack.pack(-99)) return tostring(u)',
        'return cmsgpack.pack({}) == string.char(0x90)',
        'local s=cmsgpack.pack("abc") return #s..":"..s:byte(1)',
        'local ok,e=pcall(cmsgpack.unpack,string.char(0xa1,0x61,0x62)) return tostring(ok)..":"..e',
        'local s=cmsgpack.pack({[1]=1,[3]=3}) return s:byte(1)==0x82',
    ])
    # struct
    add([
        'return struct.size("b"),struct.size("B"),struct.size("h"),struct.size("H"),struct.size("i"),struct.size("I"),struct.size("l"),struct.size("L"),struct.size("f"),struct.size("d")',
        'return struct.size("<bhi"),struct.size("!bhi"),struct.size("!bi8"),struct.size("xb")',
        'return struct.size("c3"),struct.size("<c5")',
        'return struct.pack("<i4", -2):byte(1,4)',
        'local s=struct.pack("<i4",258) return string.format("%02x%02x%02x%02x",s:byte(1,4))',
        'local s=struct.pack(">i4",258) return string.format("%02x%02x%02x%02x",s:byte(1,4))',
        'local a,b=struct.unpack("<i4I2",struct.pack("<i4I2",-2,65535)) return tostring(a)..":"..tostring(b)',
        'local s=struct.pack("<f",1.5) return string.format("%02x%02x%02x%02x",s:byte(1,4))',
        'local s=struct.pack("<d",1.5) local v=struct.unpack("<d",s) return v',
        'local s=struct.pack("<s","abc") return #s..":"..s:byte(1)..":"..struct.unpack("<s",s)',
        'local s=struct.pack("<c3","abc") return #s..":"..struct.unpack("<c3",s)',
        'local s=struct.pack("<bxi4",1,2) local a,b=struct.unpack("<bxi4",s) return #s..":"..a..":"..b',
        'local ok,e=pcall(struct.pack,"q",1) return e',
        'local ok,e=pcall(struct.unpack,"i4","a") return e',
        'local ok,e=pcall(struct.pack,"i4","x") return e',
        'local ok,e=pcall(struct.size,"s") return e',
        'local ok,e=pcall(struct.size,"=") return e',
        'local ok,e=pcall(struct.pack,"<c3","ab") return e',
    ])
    # coroutines
    add([
        'local co=coroutine.create(function(a,b) return a+b end) local ok,v=coroutine.resume(co,3,4) return tostring(ok)..":"..tostring(v)..":"..coroutine.status(co)',
        'local co=coroutine.create(function() return 1,2 end) local ok,a,b=coroutine.resume(co) return tostring(ok)..":"..a..":"..b',
        'local co=coroutine.create(function() local x=coroutine.yield(10) return x*2 end) local ok,a=coroutine.resume(co) local ok2,b=coroutine.resume(co,5) return tostring(ok)..":"..tostring(a)..":"..tostring(ok2)..":"..tostring(b)',
        'local co=coroutine.create(function() coroutine.yield(1) coroutine.yield(2) return 3 end) local r={} while coroutine.status(co)~="dead" do local ok,v=coroutine.resume(co) r[#r+1]=tostring(ok)..":"..tostring(v) end return table.concat(r,",")',
        'local co=coroutine.create(function() return 1 end) coroutine.resume(co) local ok,e=coroutine.resume(co) return tostring(ok)..":"..tostring(e)',
        'local co=coroutine.create(function() error("oops") end) local ok,e=coroutine.resume(co) return tostring(ok)..":"..tostring(e)',
        'local f=coroutine.wrap(function(a) return coroutine.yield(a).."!" end) return f("x")..f("y")',
        'local co=coroutine.create(function() return coroutine.running() end) local ok,v=coroutine.resume(co) return tostring(ok)..":"..tostring(v)',
        'return tostring(coroutine.running())',
        'local co=coroutine.create(function() return coroutine.status(coroutine.running()) end) local ok,v=coroutine.resume(co) return tostring(ok)..":"..tostring(v)',
        'local co=coroutine.create(function() local ok,e=pcall(function() coroutine.yield(1) end) return tostring(ok)..":"..tostring(e) end) local ok,v=coroutine.resume(co) return tostring(ok)..":"..tostring(v)',
        'local co=coroutine.create(function() local t={} for i=1,3 do t[i]=i end return #t end) local ok,v=coroutine.resume(co) return tostring(ok)..":"..tostring(v)',
        'local co=coroutine.create(function() end) coroutine.resume(co) return coroutine.status(co)',
        'local co=coroutine.create(function() coroutine.yield() end) return coroutine.status(co)..":"..tostring(coroutine.resume(co))..":"..coroutine.status(co)',
        'local ok,e=pcall(coroutine.resume,coroutine.create(function() coroutine.yield(1) end)) return tostring(ok)..":"..tostring(e)',
        'local co=coroutine.create(function() coroutine.yield(1) end) coroutine.resume(co) local ok,e=pcall(coroutine.resume,coroutine.running()) return tostring(ok)..":"..tostring(e)',
        'local f=coroutine.wrap(function() error("E") end) local ok,e=pcall(f) return tostring(ok)..":"..tostring(e)',
    ])
    # errors and edge cases
    add([
        'local ok,e=pcall(function() return no_such_global end) return e',
        'local ok,e=pcall(function() no_such_global=1 end) return e',
        'local ok,e=pcall(function() return math.nope end) return e',
        'local ok,e=pcall(function() math.pi=1 end) return e',
        'local ok,e=pcall(function() string.x=1 end) return e',
        'local ok,e=pcall(function() return ("x").nope end) return tostring(ok)..":"..tostring(e)',
        'local ok,e=pcall(function() local t={} t.x.y=1 end) return e',
        'local ok,e=pcall(function() local f=nil f() end) return e',
        'local ok,e=pcall(function() undefined() end) return e',
        'local ok,e=pcall(function() return #nil end) return e',
        'local ok,e=pcall(function() return #5 end) return e',
        'local ok,e=pcall(function() return nil .. "a" end) return e',
        'local ok,e=pcall(function() local a={} return a<1 end) return e',
        'local ok,e=pcall(function() local a={} return a<a end) return tostring(ok)..":"..tostring(e)',
        'local ok,e=pcall(function() return next({}, "nope") end) return e',
        'local ok,e=pcall(function() return table.sort({1,2}, function(a,b) return true end) end) return tostring(ok)',
        'local ok,e=pcall(function() return string.rep("x", -1) end) return tostring(ok)..":"..e',
        'local ok,e=pcall(function() error() end) return tostring(ok)..":"..tostring(e)',
        'local ok,e=pcall(function() return getmetatable(1) end) return tostring(ok)..":"..tostring(e)',
        'local ok,e=pcall(function() return setmetatable(1,{}) end) return tostring(ok)..":"..tostring(e)',
    ])
    return S

def main():
    snips = snippets()
    if len(snips) < 400:
        raise SystemExit(f"only {len(snips)} snippets")
    redis8 = os.environ.get('REDIS8')
    if not redis8:
        raise SystemExit("REDIS8 is not set")
    blood = shutil.which('blood')
    if not blood:
        raise SystemExit("blood not found")
    td = tempfile.mkdtemp(prefix='luadiff-')
    cli = os.path.join(td, 'luacli')
    # Blood needs both packages in a workspace; copy the sources into one here.
    ws = os.path.join(td, 'ws')
    os.makedirs(os.path.join(ws, 'pulse'))
    shutil.copy(os.path.join(ROOT, 'package.blood'), os.path.join(ws, 'pulse'))
    shutil.copytree(os.path.join(ROOT, 'src'), os.path.join(ws, 'pulse', 'src'))
    with open(os.path.join(ws, 'pulse', 'package.blood')) as f:
        pkg = f.read().replace('    test_deps: [Dep { name: "verify", source: .Blood }]\n', '')
        for line in ('    toolchain: "0.0.26"\n', '    toolchain: "0.0.21"\n'):
            pkg = pkg.replace(line, '')
    with open(os.path.join(ws, 'pulse', 'package.blood'), 'w') as f:
        f.write(pkg)
    shutil.copytree(os.path.join(ROOT, 'tools', 'lua_cli'), os.path.join(ws, 'luacli'))
    with open(os.path.join(ws, 'luacli', 'package.blood'), 'w') as f:
        f.write('Package { name: "luacli", entry: "luacli.main", src: "src", deps: [Dep { name: "pulse", source: .Path { path: "../pulse" } }] }\n')
    with open(os.path.join(ws, 'workspace.blood'), 'w') as f:
        f.write('Workspace { members: ["pulse", "luacli"], toolchain: "0.0.26" }\n')
    benv = dict(os.environ)
    # env21.sh wraps blood with a package-store HOME under .local/opt/pulse-tools/blood*/
    cand = os.path.dirname(os.path.dirname(os.path.dirname(blood)))
    if os.path.basename(os.path.dirname(os.path.dirname(blood))) == '.blood':
        benv['HOME'] = cand
    b = subprocess.run([blood, 'build', 'luacli.main', '-o', cli], cwd=ws,
                       capture_output=True, text=True, env=benv)
    if b.returncode != 0:
        raise SystemExit("building CLI failed:\n" + b.stdout + b.stderr)
    # start reference
    port = random.randint(20000, 45000)
    srv = subprocess.Popen([os.path.join(redis8, 'redis-server'), '--port', str(port),
                            '--save', '', '--appendonly', 'no', '--dir', td],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(100):
            try:
                s = socket.create_connection(('127.0.0.1', port), timeout=0.2)
                s.close()
                break
            except OSError:
                time.sleep(0.05)
        passed = 0
        failed = []
        for i, sn in enumerate(snips):
            w = wrap(sn)
            r = eval_ref(port, w)
            if r[0] == '$' and r[1] is not None:
                ref = r[1]
            else:
                ref = ("REF:" + repr(r)).encode()
            p = subprocess.run([cli], input=w.encode('utf-8'), capture_output=True)
            if p.returncode == 0 and p.stdout == ref:
                passed += 1
            else:
                failed.append((i, sn, ref, p.stdout, p.returncode, p.stderr.decode('utf-8', 'replace')))
        print(f"lua_diff: {passed}/{len(snips)} matched, {len(failed)} differed")
        for i, sn, ref, got, rc, err in failed[:40]:
            print(f"--- #{i} {sn!r}\n    ref: {ref!r}\n    got: {got!r} rc={rc} {err[:200]}")
        if len(failed) > 40:
            print(f"... and {len(failed)-40} more")
        return 0 if not failed else 1
    finally:
        srv.terminate()
        try:
            srv.wait(timeout=2)
        except Exception:
            srv.kill()
        shutil.rmtree(td, ignore_errors=True)

if __name__ == '__main__':
    sys.exit(main())
