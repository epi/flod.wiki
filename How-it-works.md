## Stages

Pipeline is composed of at least two stages (a source and a sink). Each stage is defined as a struct template, which you implement like this:

```d
<flod stage attributes>
struct SomeStage(alias Context, A...) {
    mixin Context!A;

    // implement all required methods here
}
```

Using stage attributes is like declaring that a class implements an interface. Available attributes are `@source`, `@sink` and `@filter` (all defined in flod.traits), and they require that you specify a method used to pass data between stages (`enum Method`: `pull`, `peek`, `push`, and `alloc`). Specifying input and output type is optional (it can be inferred from what previous or next stage declares), but recommended.

Push and pull work just like functions `write` and `read` on file descriptors, and I'll describe all methods in more detail later.

A source implementing the `pull` method would be declared with attribute `@source!ubyte(Method.pull)`, and you need to implement member function `pull` as follows:

```d
size_t pull(ubyte[] buf);
```

This function must fill `buf` with consecutive elements of the stream and return the number of elements written – any value less than `buf.length` means end of stream.

A pull sink will be declared with `@sink(Method.pull)` (if it can accept elements of any type), or `@sink!ubyte(Method.pull)`, if you want it to accept only `ubyte`s. A pull sink must call its source's member function `pull`, and the convention I've adopted is that it processes the entire stream within a loop (which ends when the source returns something `<buf.length`). The loop must be implemented in member function `run`. Stages that implement `run` and do all their processing there are called *drivers*.

So a pull sink that reads the entire stream and does nothing with it would look like:

```d
@sink(Method.pull)
struct NullSink(alias Context, A...) {
    mixin Context!A;

    enum bufsize = 4096;
    InputElementType[bufsize] buf;

    void run()
    {
        while (source.pull(buf[]) == buf.length) {}
    }
}
```

Now you are probably going to ask what are `InputElementType` and `source`.
They are private members of NullSink, mixed in by `mixin Context!A`. `Context` and `A` are passed to the stage (your struct template) when the pipeline is instantiated, and this happens only when all stages from source to sink are known, and I'll give more details on this in the next section.

The last attribute is `@filter`, and it is used to declare a *filter*, i.e. a stage that is both a sink and a source. A filter can use the same method on sink (input) and source (output) ends, or it can use any two different methods – there are no restrictions here. Specifying types is also optional here. Examples:

```d
@filter(Method.pull, Method.push)   // A filter that reads data using pull and writes with push.
                                    // The element type is inferred from previous and next stages.
@filter!ubyte(Method.pull)          // A filter that implements `pull` to be called by its sink, and
                                    // calls `pull` on its source.
                                    // The output element type is ubyte, and the input element type is
                                    // inferred from the previous stage.
@filter!(float, short)(Method.peek, Method.pull)  // A filter that implements `pull` to be called by its sink,
                                    // and calls `peek` and `consume` on its source.
                                    // It reads `float`s and writes `short`s.
```

I have experimented with making all attribute arguments template arguments, but when some of them were optional it quickly became confusing to read.

Again, a filter that uses active methods on both ends (i.e. peek or pull on input and push or alloc on output) is a driver and must implement member function `run`.

## Schema

Stages are added to a pipeline using free function `pipe` or member function `pipe` of `struct Schema`, both defined in module `flod.pipeline`.

The convention is that once you implement a stage as a struct template (as shown in previous section), you would use a factory function to build a pipeline with this stage. For sources, you'd write:

```d
auto produce(string foo, int bar)
{
    import flod.pipeline : pipe;
    return .pipe!MyProducer(foo, bar);
}
```

And for filters and sinks:

```d
import flod.pipeline : isSchema;
auto transmogrify(S schema, double coeff)
    if (isSchema!S)
{
    return schema.pipe!Transmogrifier(coeff);
}
```

A *schema* collects all stages and their constructor argument tuples, and the function `pipe` is used to append stages to a schema. It is called schema because it contains all the information (static and dynamic) needed to construct a pipeline but it is not yet an object that would be able to process any data.

Struct template `Schema` is defined in `flod.pipeline` and it keeps the sequence of stages as a tuple of aliases, and the arguments to be passed to stage constructors as a tuple of expression tuples.

You don't need to know anything about schemas when writing programs using existing stages.

## Pipeline instantiation

When the stage appended to a schema is a sink, the pipeline is instantiated. It is only now that each stage (a struct template) is transformed into a concrete type. The instantiated pipeline is represented by `struct Pipeline` in `flod.pipeline`. It contains just a straight tuple of all concrete stage structs.

The template mixin `Context` inserts some necessary declarations into the stage's body. Let's focus on just four of them for now:

```d
alias InputElementType;
alias OutputElementType;
@property ref auto source()();
@property ref auto sink()();
```

`InputElementType` and `OutputElementType` are the actual (unqualified) types of element received from the source and passed to the sink, respectively. If you specified them explicitly (in stage attributes), they are the same as what you specified. Otherwise, they are aliased to whatever was inferred based on the types declared by the adjacent stages in the pipeline. It is a compilation error if a stage requires an input element type that is different than the output element type from the previous stage.

