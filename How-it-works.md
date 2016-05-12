## Source, sink and filter

A pipeline is composed of at least two stages (a *source* and a *sink*). A stage that produces data to be processed by the next stage of the pipeline is a source. A stage that consumes data produced by the previous stage is a sink. Between the source and the sink there can be any number of *filters*. A filter consumes data produced by its source, transforms it in some way, and outputs the product of the transformation to be processed by its sink. A filter can be seen as a stage that is both a sink and a source.

## Methods

**flod** identifies four methods of passing data between stages of a pipeline. They are enumerated in `flod.traits.Method`. The following methods are supported:

### pull

The source must implement member function `pull`:
```d
size_t pull(T[] buf);
```

The sink owns a buffer and calls `source.pull` with a slice of this buffer so that the source fills it with data. The source needs to return the number of elements actually written. Any number less than `buf.length` means end of stream.

### push

The sink must implement member function `push`:
```d
size_t push(const(T)[] buf);
```

The source owns a buffer, fills it with data and calls `sink.push` with a slice of this buffer so that the sink processes the data. The sink needs to return the number of elements actually processed. Any number less than `buf.length` means that the sink received enough data to finish its job and doesn't want more.

### peek

The source must implement member functions `peek` and `consume`:
```d
const(T)[] peek(size_t n);
void consume(size_t m);
```

This method is particularly suited for implementing parsers. The sink requests that at least `n` elements of the stream be accessible in a contiguous slice of memory by calling `source.peek`. The source may return a slice larger than that if it's readily available, but any smaller slice means that end of stream was encountered and the slice contains all the remaining data.

When the sink is done with processing the current slice, it calls `source.consume` to remove `m` first elements from the stream.

### alloc

The sink must implement the member functions `alloc` and `commit`:

```d
bool alloc(ref T[], size_t n);
size_t commit(size_t m);
```

The source calls `sink.alloc` to request a writable slice that can accomodate at least `n` elements.
The source writes to the obtained slice and calls `sink.commit` to tell the sink that `m` elements are ready to be processed. If `commit` returns anything less than `m`, it means that the sink doesn't want more data.

Note: I don't like this API and I'm not sure what to do if the sink is not capable of allocating an `n`-element slice but can return a smaller one. There are a few cases to consider here:

- The sink cannot return a contiguous slice *at the moment*, but it we able to do so in the future. This happens in `parallel()` and in this case `alloc` blocks until the buffer will be available. This seems reasonable as it is consistent with other methods.
- The sink will never be able to return a contiguous slice of that size (e.g. it uses a fixed-size buffer, possibly a hardware-mmapped one, that is smaller).
  - Should we return the largest available slice or just throw?
- The sink could allocate a large enough slice but it already knows it will only process some part of it and won't need any further data.

## Stages

Each stage is defined as a struct template, which you implement like this:

```d
<stage attributes>
struct SomeStage(alias Context, A...) {
    mixin Context!A;

    // implement all required methods here
}
```

Using stage attributes is like declaring that a class implements an interface, except that there is no run-time polymorphism. The attributes are required so that flod can check if stages can be connected directly or an adapter needs to be inserted between them. Making the interface explicit rather than detected by introspection (as first draft versions of flod did) also makes the code self-documented and gives more sensible error messages in case something goes wrong.

Available attributes are `@source`, `@sink` and `@filter` (all defined in flod.traits), and they require that you specify which method is used to pass data between stages (`enum Method`: `pull`, `peek`, `push`, and `alloc`). Specifying input and output type is optional (it can be inferred from what previous or next stage declares), but recommended.

Push and pull work just like functions `write` and `read` on file descriptors, and I'll describe all methods in more detail later.

A source implementing the `pull` method would be declared with attribute `@source!ubyte(Method.pull)`, and you need to implement member function `pull` as defined in previous section.

A pull sink would be declared with `@sink(Method.pull)` (if it can accept elements of any type), or `@sink!ubyte(Method.pull)`, if you want it to accept only `ubyte`s. A pull sink must call its source's member function `pull`, and the convention I've adopted is that it processes the entire stream within a loop (which ends when the source returns something `<buf.length`). The loop must be implemented in member function `run`. Stages that implement `run` and do all their processing there are called *drivers*.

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

With UFCS, this allows chained calls like with ranges:

```d
import flod : discard; // a null sink
produce("foo", 42).transmogrify(1.337).discard();
```

A *schema* collects all stages and their constructor argument tuples, and the function `pipe` is used to append stages to a schema. It is called schema because it contains all the information (static and dynamic) needed to construct a pipeline but it is not yet an object that would be able to process any data.

Struct template `Schema` is defined in `flod.pipeline` and it keeps the sequence of stages as a tuple of aliases, and the arguments to be passed to stage constructors as a tuple of expression tuples.

You don't need to know anything about schemas when writing programs using existing stages.

## Pipeline instantiation

The pipeline is instantiated if the stage appended to the schema using `Schema.pipe` is a sink-only stage. It is only now that each stage (up to now a struct template) is transformed into a concrete type. A pipeline instance is represented by `struct Pipeline`, that contains a tuple of all these concrete stage structs. Each of them is instantiated from a struct template by passing the resolved input and output element types as well as the type of the entire `Pipeline` as arguments to template mixin `Context`.
Based on these types, the template mixin `Context` inserts some necessary declarations into the stage's body. Let's focus on just four of them for now:

```d
alias InputElementType;
alias OutputElementType;
@property ref auto source()();
@property ref auto sink()();
```

`InputElementType` and `OutputElementType` are the actual (unqualified) types of element received from the source and passed to the sink, respectively. If you specified them explicitly (in stage attributes), they are the same as what you specified. Otherwise, they are aliased to whatever was inferred based on the types declared by the adjacent stages in the pipeline. It is a compilation error if a stage requires an input element type that is different than the output element type from the previous stage.

`source` and `sink` are properties that give the stage access to the previous and next stage, respectively. 

Once the types of all stages and the `Pipeline` are resolved, an instance of `Pipeline` is created on the stack. Constructors are then called for all stages. Every stage's sink and source are constructed *before* that stage.
After that, driver's `run` member function is called to perform all the processing.

## Implicit adapters

Suppose we have a `@source(Method.pull)` and a `@sink(Method.push)`. We can't connect them directly because none of them is aware of the need to call the other, and there is no buffer that could be filled by `pull` and passed to `push`.

One solution to that would be to insert a filter that would drive the pipeline and pass unchanged data from the source to the sink until either of them signals end-of-stream.
```d
@filter(Method.pull, Method.push)
struct PullPush(alias Context, A...) {
    mixin Context!A;
    void run() {
        auto buf = new InputElementType[4096];
        size_t n;
        do {
            n = source.pull(buf);
            if (n > 0)
                n = sink.push(buf[0 .. n]);
        } while (n == 4096);
    }
}
```

Fortunately, this (and the other 11) adapters are already implemented in `flod.adapter`, allowing any incompatible stages to be connected.

What's even better, flod detects that a pair of stages cannot be connected directly and automatically inserts the appropriate default adapter upon pipeline instantiation. Currently, the implicitly inserted adapters use buffers allocated with `std.experimental.allocator.mallocator` but it's possible to specify an adapter explicitly and pass it a buffer implementation based on a different allocator.

## Pipelines with multiple drivers

Now suppose there is a `@source(Method.push)` and a `@sink(Method.pull)`. Both stages are drivers. The source implements `run` which calls its sink's `push` with consecutive slices of the stream. The sink also implements `run` and it calls its source's `pull`, receiving the stream in chunks. Connecting these two stages is possible, but a bit more complex than in the pull-push case.

First, we need a way to execute two or more drivers concurrently. In D, there are at least two standard ways of doing that – every extra driver can be run in a fiber (`core.thread.Fiber`) or a thread (`core.thread.Thread`).

Next, we need to define the hierarchy of drivers, i.e. which driver should be the *primary driver*, called first when the pipeline is instantiated, and in what order the other drivers will be spawned. Although virtually any order could be made to work (except for pipelines with external drivers, see below), flod runs drivers right-to-left, with the rightmost driver as the primary one.

Finally, having a pipeline with `N` drivers implies that there are `N-1` passive filters, i.e. filters that use passive methods on both ends (push or alloc on input, pull or peek on output). Each passive filter needs to take care of spawning the next driver. The template mixin `Context` inserts a special property into the stage declaration that gives access to it:
```d
@property ref auto nextDriver()();
```

Flod requires that a passive filter implements member function `spawn` that uses this property to run the next driver, e.g. in a fiber:
```d
void spawn()()
{
    import core.thread : Fiber;
    this.secondary = new Fiber({ nextDriver.run(); });
}
```
or in a thread:
```d
void spawn()()
{
    import core.thread : Thread;
    this.secondary = new Thread({ nextDriver.run(); });
}
```

The passive filter's member functions are now called from both drivers' contexts. With fibers, the passive filter needs to switch between these contexts explicitly, when the sink starves or when the source produces enough data to serve current sink's request. With threads, the passive filter needs to ensure synchronization between them.

Four of the default adapters implemented in `flod.adapter` are passive filters that just pass unchanged data from source to sink, and they are all based on fibers. These are: `pushPull`, `pushPeek`, `allocPull` and `allocPeek`. In our example, connecting the push-source to the pull-sink would make flod insert a `pushPull` adapter implicitly.

## Stages implementing multiple methods

You can decorate stage declaration with more than one stage attribute (`@source`, `@filter` and `@sink`), as long as the only thing that changes is the methods used.

```d
@filter(ubyte, ubyte)(Method.pull)
@filter(Method.peek, Method.pull)   // fine, no need to repeat types
struct Stage(alias Context, A...) { /* ... */ }
// Stage can be either a pull-pull or peek-pull filter.
```

```d
@sink(double)(Method.push)
@sink(int)(Method.alloc)  // error, conflicting types
struct Stage(alias Context, A...) { /* ... */ }
```

```d
@filter(Method.pull)
@source(Method.peek)      // error, a stage can't be a filter
                          // and a source at the same time
struct Stage(alias Context, A...) { /* ... */ }
```

When multiple methods (or method pairs, for filters) are available for a stage, flod chooses the one that will minimize the global cost of implicit adapters in the pipeline. The cost is currently computed based on some arbitrary constants for each type of adapter. Cost of direct connection is 0. Copying data or switching contexts increase this cost. Of course, copying is not always equally expensive. For example, in a pipe with a decompressor that decompresses a heavily compressed stream, copying on the compressed side will take much less time than on the uncompressed side. You can override the computed set of adapters by inserting appropriate adapters manually.

TODO: Tweaking the set of adapters would be easier if flod had an option to show which methods were chosen and what adapters were added. It's quite easy to implement, it was there in some early versions.

The `Context` mixin adds two `enum`s that should be used to enable parts of the stage implementation specific for a given method or pair of methods. For example:

```d
static if (inputMethod == Method.push && outputMethod == Method.push) {
    size_t push(const(InputElementType)[] chunk) {
        return sink.push(chunk);
    }
} else static if (inputMethod == Method.pull && outputMethod == Method.pull) {
    size_t pull(InputElementType[] chunk) {
        return source.pull(chunk);
    }
}
```

The main application of this feature is when the stage does something simple and the cost of added adapters would be irrationally high compared to that. See `take` in package `flod` for an example.

## External drivers

In order to allow using pipelines as input or output ranges, there is a special case of source or sink drivers that do not implement `run`, but instead they implement either output range interface (sources) or input range interface (sinks). It's an error if both source and sink are non-runnable drivers.

In case the source or the sink is an active one, but implements range interface instead of member function `run`, the pipeline is not instantiated on the stack, but a reference counted object is created using some default allocator (currently hardcoded to mallocator) and returned from `Schema.pipe` when the final stage (sink) is appended.

An output range pipeline uses the source as primary driver, and the remaining drivers are spawned left-to-right. There were a few complications with that, most of them are already solved. The only wan that remains only partially solved is that when some fiber-based passive filters are used, some data written to the output range may be stuck in a passive filter's buffer, while its sink waits for `peek` or `pull` to return the requested number of elements. The current solution is to flush the pipeline in the desctructor by calling `stop` on each passive filter so that it can tell the sink-driven side there is no more data, and terminate the fiber or thread. There should probably be a way to flush the output range earlier.

See `flod.range` for example implementations.
