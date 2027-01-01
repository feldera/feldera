//! Writes the circuit profile document, whole or one worker at a time.

use serde::Serialize;
use std::io::{Error as IoError, Result as IoResult, Write as IoWrite};

/// Writes a circuit profile document as JSON.
/// (This abstraction is reused by the coordinator)
pub struct ProfileJsonWriter<W: IoWrite> {
    writer: W,
    workers: usize,
}

impl<W: IoWrite> ProfileJsonWriter<W> {
    /// Starts the document.
    pub fn begin<M: Serialize + ?Sized>(
        mut writer: W,
        metrics: Option<&M>,
    ) -> Result<Self, IoError> {
        writer.write_all(b"{")?;
        if let Some(metrics) = metrics {
            writer.write_all(b"\"metrics\":")?;
            serde_json::to_writer(&mut writer, metrics)?;
            writer.write_all(b",")?;
        }
        writer.write_all(b"\"worker_profiles\":[")?;
        Ok(Self { writer, workers: 0 })
    }

    pub fn worker<T: Serialize + ?Sized>(&mut self, worker: &T) -> Result<(), IoError> {
        if self.workers > 0 {
            self.writer.write_all(b",")?;
        }
        serde_json::to_writer(&mut self.writer, worker)?;
        self.workers += 1;
        Ok(())
    }

    /// Ends the document with the hosts that ran the workers and the circuit
    /// graph.
    pub fn finish<H: Serialize + ?Sized, G: Serialize + ?Sized>(
        mut self,
        hosts: &H,
        graph: &G,
    ) -> Result<W, IoError> {
        self.writer.write_all(b"],\"hosts\":")?;
        serde_json::to_writer(&mut self.writer, hosts)?;
        self.writer.write_all(b",\"graph\":")?;
        serde_json::to_writer(&mut self.writer, graph)?;
        self.writer.write_all(b"}")?;
        Ok(self.writer)
    }

    /// The underlying writer
    pub fn writer_mut(&mut self) -> &mut W {
        &mut self.writer
    }
}

/// The chunks of a circuit profile document, which concatenate to the whole document.
///
/// The first chunk holds the start of the document and the first worker, each further chunk
/// one more worker, and the last chunk the end of the document with the hosts and the graph. With no
/// workers, the one chunk holds the whole document. An error ends the chunks.
pub struct ProfileChunks<M, I, H, G> {
    state: ChunksState<M, I, H, G>,
}

/// How far [`ProfileChunks`] has written the document.
enum ChunksState<M, I, H, G> {
    /// The document has not started.
    Start {
        /// The metric catalog.
        metrics: M,
        /// The workers' profiles.
        workers: I,
        /// The hosts that ran the workers.
        hosts: H,
        /// The circuit graph.
        graph: G,
    },

    /// The document has started, and `workers` are still to come.
    Workers {
        /// The document's writer, which holds the chunk being written.
        writer: ProfileJsonWriter<Vec<u8>>,
        /// The profiles of the workers not yet written.
        workers: I,
        /// The hosts that ran the workers.
        hosts: H,
        /// The circuit graph.
        graph: G,
    },

    /// The document has ended, or failed.
    Done,
}

impl<M, I, H, G> ProfileChunks<M, I, H, G>
where
    M: Serialize,
    I: Iterator,
    I::Item: Serialize,
    H: Serialize,
    G: Serialize,
{
    /// Prepares the chunks of a document; writing starts at the first call to `next`.
    ///
    /// # Arguments
    ///
    /// * `metrics` - The metric catalog, written as the document's `metrics`.
    /// * `workers` - The workers' profiles, in worker order, written as `worker_profiles`.
    /// * `hosts` - The hosts that ran the workers, written as `hosts`.
    /// * `graph` - The circuit graph, written as `graph`.
    ///
    /// # Returns
    ///
    /// An iterator over the document's chunks.
    pub fn new<T>(metrics: M, workers: T, hosts: H, graph: G) -> Self
    where
        T: IntoIterator<IntoIter = I>,
    {
        Self {
            state: ChunksState::Start {
                metrics,
                workers: workers.into_iter(),
                hosts,
                graph,
            },
        }
    }
}

impl<M, I, H, G> Iterator for ProfileChunks<M, I, H, G>
where
    M: Serialize,
    I: Iterator,
    I::Item: Serialize,
    H: Serialize,
    G: Serialize,
{
    type Item = IoResult<Vec<u8>>;

    /// Writes the next chunk of the document.
    ///
    /// # Returns
    ///
    /// The chunk, the error that ended the document, or `None` once the document has ended.
    fn next(&mut self) -> Option<Self::Item> {
        match std::mem::replace(&mut self.state, ChunksState::Done) {
            ChunksState::Start {
                metrics,
                workers,
                hosts,
                graph,
            } => match ProfileJsonWriter::begin(Vec::new(), Some(&metrics)) {
                Ok(writer) => {
                    self.state = ChunksState::Workers {
                        writer,
                        workers,
                        hosts,
                        graph,
                    };
                    self.next()
                }
                Err(error) => Some(Err(error)),
            },
            ChunksState::Workers {
                mut writer,
                mut workers,
                hosts,
                graph,
            } => match workers.next() {
                Some(worker) => Some(writer.worker(&worker).map(|()| {
                    let chunk = std::mem::take(writer.writer_mut());
                    self.state = ChunksState::Workers {
                        writer,
                        workers,
                        hosts,
                        graph,
                    };
                    chunk
                })),
                None => Some(writer.finish(&hosts, &graph)),
            },
            ChunksState::Done => None,
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::{ProfileChunks, ProfileJsonWriter};
    use serde::{Serialize, Serializer, ser::Error as _};

    /// The document as one value, for comparison with what the writers produce.
    #[derive(Serialize)]
    struct Document<'a> {
        metrics: &'a [&'a str],
        worker_profiles: &'a [u32],
        hosts: &'a [&'a str],
        graph: Option<&'a str>,
    }

    /// The writer puts the metrics, the workers in order, the hosts, and the graph in one object.
    #[test]
    fn writer_writes_the_metrics_the_workers_the_hosts_and_the_graph() {
        let mut writer = ProfileJsonWriter::begin(Vec::new(), Some(&["a_count"])).unwrap();
        writer.worker(&1).unwrap();
        writer.worker(&2).unwrap();
        let document = writer.finish(&["host"], &Some("graph")).unwrap();
        assert_eq!(
            String::from_utf8(document).unwrap(),
            r#"{"metrics":["a_count"],"worker_profiles":[1,2],"hosts":["host"],"graph":"graph"}"#
        );
    }

    /// Without metrics, the document starts with the workers.
    #[test]
    fn writer_leaves_out_absent_metrics() {
        let writer = ProfileJsonWriter::begin(Vec::new(), None::<&[&str]>).unwrap();
        let document = writer.finish(&[(); 0], &None::<()>).unwrap();
        assert_eq!(
            String::from_utf8(document).unwrap(),
            r#"{"worker_profiles":[],"hosts":[],"graph":null}"#
        );
    }

    /// The chunks concatenate to the document, with one chunk per worker plus the closing one.
    #[test]
    fn chunks_concatenate_to_the_document() {
        let metrics = ["a_count", "b_seconds"];
        for workers in [0, 1, 3] {
            let profiles: Vec<u32> = (0..workers).collect();
            let expected = serde_json::to_string(&Document {
                metrics: &metrics,
                worker_profiles: &profiles,
                hosts: &["host"],
                graph: Some("graph"),
            })
            .unwrap();
            let chunks: Vec<Vec<u8>> =
                ProfileChunks::new(metrics, profiles, ["host"], Some("graph"))
                    .collect::<Result<_, _>>()
                    .unwrap();
            let expected_chunks = if workers == 0 {
                1
            } else {
                workers as usize + 1
            };
            assert_eq!(chunks.len(), expected_chunks);
            assert_eq!(chunks.concat(), expected.as_bytes());
        }
    }

    /// A worker that fails to serialize.
    struct Unserializable;

    impl Serialize for Unserializable {
        fn serialize<S: Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
            Err(S::Error::custom("no profile"))
        }
    }

    /// An error ends the chunks.
    #[test]
    fn chunks_end_at_an_error() {
        let mut chunks = ProfileChunks::new(["a_count"], [Unserializable], (), ());
        assert!(chunks.next().unwrap().is_err());
        assert!(chunks.next().is_none());
    }
}
