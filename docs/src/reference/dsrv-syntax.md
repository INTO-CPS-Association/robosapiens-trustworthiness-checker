# DSRV syntax

This page describes how to write DSRV declarations and expressions. Start with
the [DSRV tutorial](../tutorials/write-dsrv-monitor.md) if you are writing your
first monitor. For `language` and `use experimental` declarations,
see [DSRV dialects and experiments](dsrv-language-settings.md). For type
annotations, inference and conversions, see [DSRV type system](dsrv-types.md).

## Declarations and equations

A specification is a sequence of declarations. `in x: Int`, `out y` and `aux a`
declare an input, an output and an auxiliary stream. Inputs require a type;
outputs and auxiliaries may omit it. `var` is an older spelling of `aux`. An *equation* `y = e`
defines an output or auxiliary stream. Inputs have no equation, and a stream
has at most one: a second equation for the same stream is an error.

An output or auxiliary stream can be declared and defined on one line:

```dsrv
in x: Int
out y: Int = x + 1
aux a = default(y[1], 0)
```

This is the same specification as declaring each stream and writing its
equation separately. The checker prints specifications in that separate
form.

Type annotations use forms such as `Int`, `List<Float>` and
`Struct<level: Int, ...>`. See [DSRV type system](dsrv-types.md) for the
available types, inference and conversions.

## Type declarations

`type Reading = Struct<level: Int, valid: Bool>` names a structural alias.

See [type aliases](dsrv-types.md#type-aliases) for their scope and meaning.

## Operators

The operators, from highest to lowest precedence, are:

| Operators | Meaning | Associativity |
|---|---|---|
| calls, field access, `x[n]` | application, fields, stream history | left |
| `**` | exponentiation | right |
| unary `-`, `!`, `not` | numeric and Boolean negation | right |
| `as` | cast | left |
| `*`, `/`, `%` | multiplication, division, remainder | left |
| `+`, `-` | addition and subtraction | left |
| `<`, `<=`, `>`, `>=` | ordering | left |
| `==`, `!=` | equality and inequality | left |
| `&&`, `and` | conjunction | left |
| `||`, `or` | disjunction | left |
| `=>` | implication | left |
| `++` | string concatenation | left |

`and`, `or`, and `not` are reserved aliases for `&&`, `||`, and `!`.

`value as Type` writes a cast. See [casts and numeric types](dsrv-types.md#casts-and-numeric-types)
for accepted conversions, integer-literal inference and rounding. `as`,
`trunc`, `floor`, `ceil`, and `round` are reserved in every DSRV file and
need no experiment declaration.

Integer power is checked: overflow terminates evaluation, and an integer
exponent must be non-negative. Power of two `Int`s is an `Int`, and of two
`Float`s a `Float`. It is right-associative and binds above unary minus:
`2 ** 3 ** 2` is 512, while `-2 ** 2` is -4.

`==` and `!=` compare whole values, including structs:
`{x: 1, label: "p"} == {label: "p", x: 1}` is `true`, since field order does
not matter, and nested structs compare field by field. A value of one
operand's type must be usable as the other's, so comparing closed structs with
different fields, or structs with different field types, is a type error. A value of a permissive struct type
(`Struct<x: Int, ...>`) is compared with all its fields, the extra ones too.

Equality also follows the [numeric typing rules](dsrv-types.md#casts-and-numeric-types).

For example:

```dsrv
in base: Int
in exponent: Int
out different: Bool = base != exponent
out signed_power: Int = (-base) ** exponent
out both_positive: Bool = base > 0 and exponent > 0
```

## Literals

`true` and `false` are Boolean literals, quoted strings such as `"ready"`
have type `Str`, and `()` is the `Unit` value. `(1, "ready")` is a tuple of
type `(Int, Str)`. A comma makes a tuple, so `(1,)` has type `(Int,)` while
`(1)` is `1`. Printed specifications write `Tuple(1, "ready")`, which is also
accepted.
Lists can be written `[1, 2]` or `List(1, 2)`.

Integer source magnitudes are limited to `i64::MAX`, so literals range from
`-9223372036854775807` through `9223372036854775807`.

Floats include `0.5`, `1e6`, `1E-6`, and `1.5e+3`; a digit is required on
each side of the decimal point, so `1.0` is a Float and `1.` is not.
Leading-zero mantissas are allowed. Float underflow
rounds to signed zero, while a source literal that overflows to infinity is
rejected. `NaN`, `inf`, and `Infinity` remain identifiers rather than numeric
literals.

## Object literals

`{x: 1, label: "p"}` builds a struct value. A field name is an identifier
or, for any other name, a quoted string. A field whose value is the stream or
binder of the same name can be written by its name alone:

```dsrv
in x: Int
in label: Str
out reading: Struct<x: Int, label: Str, "unit name": Str> = {x, label, "unit name": "mm"}
```

Here `{x, label, …}` is `{x: x, label: label, …}`. A quoted field name has no
short form, and naming the same field twice is an error.

### Struct update

`{ field: value, ..base }` is the struct `base` with the fields it names
replaced. The base comes last, after the fields. The update has the base's
type, so every field it names must be one of that type's, and each value must
have that field's type. The other fields keep the base's values:

```dsrv
type Reading = Struct<x: Int, label: Str, valid: Bool>
in reading: Reading
out checked: Reading = { valid: reading.x >= 0, ..reading }
```

Fields take the same short forms as in an object literal, and a trailing
comma may follow the base. `{ ..base }` is the base itself. The base can be
any struct-typed expression, such as a stream, a field, or a call:
`{ sequence: Some(n), ..empty(head) }` builds on what `empty` returns. A
field the base's type lacks, a field named twice, and a base that is not a
struct are all errors.

## Delimited lists

One trailing comma is allowed in delimited value, call, variable-set, and
collection, tuple, or struct type lists:

```dsrv
in values: List<Int,>
out first: Int = List.get(values, 0,)
out count: Int = List.len(values,)
```

Lambda parameters and function types do not gain a trailing-comma form.

## Conditional chains

Use nested `else if` for a conditional chain. There is no `elif` keyword:

```dsrv
in temperature: Int
out level: Int = if temperature > 90 then 2
                else if temperature > 70 then 1
                else 0
```

## Functions

`\x: Int -> x + 1` is a function of one parameter; `\acc: Int, x: Int -> acc + x`
takes two. A function can be called in place, as in `(\n: Int -> n * 2)(s)`,
or passed to `List.map`, `List.filter` and `List.fold`.

A parameter's type can be left out when a concrete type is already supplied
by a list callback, an expected function type, the arguments of a function
called in place, or the signature of a `def` it is passed to. Otherwise
annotate it before checking the body.

```dsrv
in xs: List<Int>
out ys: List<Int> = List.map(\x -> x + 1, xs)
out s: Int = List.fold(\acc, x -> acc + x, 0, xs)
out d: Int = (\n -> n * 2)(s)
out zs: List<Float> = List.map(\a -> a * 2.0, List(1.0, 2.0))
```

In the last line the list supplies `Float` for `a`. A parameter written with a
type keeps that type, and the context must agree with it. Later expressions do
not resolve an unknown parameter type.

See [generic function arguments](dsrv-types.md#generic-function-arguments)
for a callback passed to a generic `def`.

See [function compatibility](dsrv-types.md#function-compatibility) for using
function values and callbacks at expected types.

## History and collection access

Square brackets on variables are stream-history access: `x[1]` reads one
earlier logical tick of the stream. They are not general collection indexing. Use
`List.get(values, index)` for a dynamic list lookup.

## Experimental features

These features require explicit opt-in through `use experimental`. See
[language settings](dsrv-language-settings.md#experiments) for the experiment
registry and supported runtimes.

### Generic aliases

**Experimental:** `use experimental::generics`.

An alias may take parameters, for example
`type Boxed<T> = Struct<value: T>`. Use it as `Boxed<Int>`.
See [generic aliases](dsrv-types.md#generic-aliases) for their typing rules.

### Tagged unions and `match`

**Experimental:** `tagged_unions` for unions and constructors;
`pattern_matching` for `match`, `matches` and patterns. Declare both when using
them together:

```dsrv
use experimental::{tagged_unions, pattern_matching}

type State = Union<Stopped, Moving: Int>
```

A union names its alternatives. An alternative either carries a payload,
written after its tag, or carries none. Alternatives are a set, so
`Union<Stopped, Moving: Int>` and `Union<Moving: Int, Stopped>` are the same
type, and a repeated tag is rejected.

**Tags are capitalised, and names that bind are not.** In a file that has
taken on `tagged_unions`, a capitalised name in an expression is a tag, so
that file cannot also name a stream or a lambda parameter with a capital,
and says so where the name is declared.

**Constructors** are written as the tag, with the payload in parentheses when
the alternative carries one:

```dsrv
aux state: State
state = Moving(speed)
```

Which union a tag belongs to comes from the type the expression is expected
to have, so libraries can share tag names. Where nothing says which union is
meant — an operand of `==`, or a `match` scrutinee — the union is named:
`State::Moving(speed)`. A tag that cannot be resolved is reported, and the
message names the unions in scope that do have it.

**`match`** decides between arms, and only the selected arm is evaluated:

```dsrv
out speed: Int
speed = match(state) {
  Moving(n) if n > limit -> limit,
  Moving(n) -> n,
  Stopped -> 0,
}
```

A pattern is a tag with an optional payload pattern, a tuple `(a, b)`, a list
`[a, b]`, a struct `{ field: p, .. }`, an `Int`, `Str`, `Bool` or `Unit`
literal, an `Int` range (`1..5`, `1..=5`), alternatives joined by `|`, a
lower-case name that binds what it matched, `name @ pattern`, or `_`. A
`Float` is not a pattern: comparing one with an operator says what was meant.
Or-alternatives bind the same names, and a name a pattern binds is in scope
for that arm's guard and body only.

A struct pattern matches a value with exactly the fields it names, unless it
ends in `..`, which allows others. A closed struct type has all its fields, so
a pattern without `..` that leaves one out can never match it, and is a type
error naming the omitted fields: with `s: Struct<a: Int, b: Int>`, write
`{ a: v, .. }` or `{ a: v, b: _ }`, not `{ a: v }`.

Arms must leave no value unmatched: a union names every alternative, and
anything else ends with a pattern that matches whatever it is given. An arm
with a guard covers nothing, because its guard may refuse the value its
pattern matched.

**`matches(e, p)`**, with an optional guard, reports whether one pattern
selects:

```dsrv
out moving: Bool
moving = matches(state, Moving(n) if n > 0)
```

A scrutinee that has no value gives the `match` no value either, rather than
falling through to a later arm, and so does a guard without one.

### Newtypes

**Experimental:** `use experimental::newtypes`.

`newtype` declares a type that is distinct from every other type, including
the type it is written over:

```dsrv
use experimental::{newtypes}
newtype Meters = Float
newtype Feet = Float
in x: Float
out m: Meters = Meters::new(x)
out back: Float = Meters::value(m)
```

A `Feet` is not accepted where a `Meters` is expected, and a `Meters` is not a
`Float`. `Name::new(x)` makes a newtype value from its representation and
`Name::value(x)` reads it back. **Only the module that declares the newtype
may write them**; other modules call the functions it exports, which decide
what makes a valid value.

A newtype may take parameters, as a [generic alias](#generic-aliases) does,
and a parameter need not appear in the representation:

```dsrv
use experimental::{newtypes, generics, functions}
newtype Journal = Unit
newtype Producer = Unit
newtype Instant<D> = Float
def at<D>(x: Float) -> Instant<D> = Instant::new(x)
def later<D>(a: Instant<D>, b: Instant<D>) -> Bool =
  Instant::value(b) > Instant::value(a)
in x: Float
aux start: Instant<Journal> = at(0.0)
aux now: Instant<Journal> = at(x)
out moved: Bool = later(start, now)
```

`Instant<Journal>` and `Instant<Producer>` are different types, so a call that
mixes them is a type error. Parameters are inferred as for any
[generic function](dsrv-types.md#generic-function-arguments). Parameters that
only distinguish domains are conventionally newtypes over `Unit`.

A newtype's identity is its *brand*: the declaring module's path, its name and
its arguments, as in `std::time::Instant<app::JournalTime>`. Aliases and
imports keep the brand; renaming or moving the declaration changes the brand.

A `List<Meters>` is an ordinary list of newtype values. JSON writes a newtype
value as `{"$newtype": "<brand>", "value": <representation>}`, reserving
`$newtype` as a union reserves `$tag`, and standard output writes the brand
followed by `::new(…)`. A [constant](#constants) can hold a newtype value.

### Duration literals

**Experimental:** `use experimental::duration_literals`.

A number with a unit suffix is a duration of type `std::time::Duration<D>`.
The time domain `D` comes from the declared type the literal is checked
against, or from another argument of the same call:

```dsrv
use experimental::high_level_dsrv
use std::time::{Duration, TimeInterval}
use std::option::Option
newtype JournalTime = Unit
const budget: Duration<JournalTime> = 100 ms
in reassessment_interval: Option<TimeInterval<JournalTime>>
out reassessment_late: Bool = std::time::exceeds(reassessment_interval, budget)
```

| Suffix | Seconds |
|---|---:|
| `ns` | 0.000000001 |
| `us`, `µs`, `μs` | 0.000001 |
| `ms` | 0.001 |
| `s` | 1 |
| `min` | 60 |
| `h` | 3600 |
| `d` | 86400 |

Decimal and scientific notation are accepted, and spaces or tabs may separate
the number from its suffix: `100ms`, `0.1 s` and `1e-1 s` are exactly the same
duration. `-100 ms` is a negative duration, and a day is always 86400
seconds. The suffixes remain available as stream names.

### Named functions

**Experimental:** `use experimental::functions`.

Named functions use `def`:

```dsrv
use experimental::{functions}

def double(n: Int) -> Int = n * 2

in x: Int
out y: Int = double(x)
```

### Local streams

**Experimental:** `use experimental::local_streams`; on a `def`, also
`functions`.

A `where` block gives an `aux` or `out` equation, or a `def`, local streams
that are private to it and keep their own history:

```dsrv
use experimental::{local_streams, functions, generics}

def is_positive(n: Int) -> Bool = n > 0
def remembered<T, selected: (T -> Bool)>(input: T) -> Bool = seen
where {
  seen: Bool = default(seen[1], false) || selected(input)
}

in x: Int
out ever_positive: Bool = remembered::<is_positive>(x)
out total: Int = previous + x
where {
  previous: Int = default(total[1], 0)
}
```

For `x` = `2`, `-1`, `3`, `total` is `2`, `1`, `4`. A local stream is written
`name = expression` or `name: Type = expression`, and may have a `where` block
of its own. It can refer to enclosing streams, constants and functions, to the
other local streams of its block in any order, and to the history of the
equation it belongs to. It shadows outer names, cannot be named outside its
block, and advances on every tick, even when a conditional does not select its
result. A `where` block cannot declare an `in`, an `out` or a `def`.

A `def` with a `where` block is a *stream function*: each written call has its
own local streams. A call must be the whole right-hand side of an `aux`, `out`
or local stream equation, or the whole result of another stream function, so
bind it to a local stream to use it in a larger expression. Calls need
[runtime support](runtime-capabilities.md).

A fixed parameter of a stream function is declared with its type inside `<…>`,
after any type parameters, as `selected: (T -> Bool)` is above, and supplied
with `::<…>` at the call. A fixed argument is a named `def` or a value that
does not depend on a stream; a lambda is refused.

### Constants

**Experimental:** `use experimental::constants`.

`const n: Int = 3` declares a constant.
A constant is checked at its declared type and evaluated before the monitor
starts. Initializers support literals, arithmetic, casts and containers, and
may name other constants, including ones declared later. They use the same
typing rules as equations; invalid initializers are reported while the model is read.

A constant keeps its declared type wherever it is used. The literal in
`const c: Float = 3` adopts `Float`, but a declared `Int` constant does not:
with `n: Int`, both `const c: Float = n` and `2.0 * n` are type errors.
Use `2.0 * (n as Float)` to convert it explicitly; for `n = 3`, this gives `6.0`.

### Lazy conditionals

**Experimental:** `use experimental::lazy_if`.

Only the selected branch of an `if` runs, with its own local timeline.
This experiment requires the `dataflow` or `reconf-dataflow` runtime.
