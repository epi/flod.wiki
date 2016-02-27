# API design

## Basics

Flod identifies four methods of passing stream data between source and sink.
- pull – sink manages its own buffer and requests the source to fill it with a chunk of data.
- peek/consume – sink requests the source to provide a slice of source-managed buffer with at least n elements, processes the slice and informs the source how many elements have been processed.
- push – source manages its own buffer and requests the sink to process a chunk of data stored in the buffer.
- alloc/commit – source requests the sink to provide a writable slice of sink-managed buffer capable of storing at least n elements, fills the slice and informs the sink how many elements were written.

A single pipeline can combine filters using any of these methods, and flod is able to adapt their interfaces. Adapters are of three basic flavors:
- passive-to-active or active-to-passive – the adapter only needs to buffer or copy the data between filters.
- passive-to-passive – the adapter needs to implement `run()` or `step()` where it actively reads the data from the passive source and writes it to the passive sink.
- active-to-active – most complex, require fibers to switch context between source and sink.

## Stream sequences

A sequence of streams is useful e.g. when manipulating file archives or writing a media player with playlists. A passive sink is informed about the beginning and the end of each stream by a call to `open()` or `close()`, respectively. An active sink calls `next()` to start reading next stream in the sequence.

## Metadata

Metadata can carry the information about the audio encoding format and sampling frequency alongside a stream of raw PCM data, or the name of the file extracted from the archive. They are implemented as key/value pairs, where keys are strings like "audio.samplerate" or "file.name", and values can be of any type. 
An active source writes the metadata to the sink using the `set()` function. An active sink reads the metadata using `get()`.
Passive filters should expose all the metadata keys they support.

TODO: are dynamic metadata keys necessary?
TODO: define semantics of unsupported keys (error or silently ignore).

## Multiplexing

Since a multiplexer has many sources and needs to synchronize reading from all of them, it is always an active sink.
Conversely, a demultiplexer is always an active source, synchronously writing to all of its sinks.

It shouldn't be a problem, thanks to adapters.

    auto pl = fromFile("presentation.ogv").oggDemux(
        pipe.vorbisDecode.playPcm,
        pipe.theoraDecode.sdlVideoPlayer);

    auto video = dirEntries("frames").forEachFile.decodePng.ffmpegEncode(params);
    auto audio = fromFile("soundtrack.mp3");
    auto pl = ffmpegMux(video, audio).toFile("movie.avi");

## Using pipelines

A complete pipeline starts with a source and ends with a sink and is capable of performing the entire data processing when `run()` is called on it.

    // take uses metadata to convert 10.seconds to # of samples
    // asWave uses metadata to fill in the header
    auto p = captureAudio(44100, 16, 2).take(10.seconds).asWave.toFile(File("voice.wav"));
    p.run();

An input pipeline starts with a source and ends with a source and can be used as an input stream, providing either peek/consume or pull interface, or as an input range, allowing the stream to be read by chunk or by line. The ranges implement both internal and external iteration styles.

    foreach (line; curlDownload("http://example.com/file.gz").unzip.byLine)
        writeln(line);

An output pipeline starts with a sink and ends with a sink and can be used as an output stream, providing either alloc/commit or push interface, or as an output range, which can be used e.g. with `formattedWrite()`.

## Parallelization

Automatic parallelization is considered for the future, i.e. running each stage in separate thread, with appropriate additional buffering.