use zenoh_proto::{
    SessionError,
    exts::QoS,
    fields::{Reliability, WireExpr},
    keyexpr,
    msgs::*,
};

use crate::{api::session::Session, config::ZSessionConfig, io::transport::ZTransportLinkTx};

/// An active liveliness token declaration.
///
/// Peers discover the token through their own liveliness queries; the token
/// exists from the successful declaration until [`Self::undeclare`] or the
/// session ends. Dropping the handle does not undeclare: call
/// [`Self::undeclare`] to withdraw the announcement.
pub struct Token<'a, 'transport, 'resources, Config>
where
    'resources: 'transport,
    Config: ZSessionConfig + 'resources,
{
    session: &'a Session<'transport, 'resources, Config>,
    id: u32,
}

impl<'a, 'transport, 'resources: 'transport, Config> Token<'a, 'transport, 'resources, Config>
where
    Config: ZSessionConfig + 'resources,
{
    /// The declaration's wire identifier.
    pub fn id(&self) -> u32 {
        self.id
    }

    /// Send the token undeclaration and consume the handle.
    ///
    /// The identifier is not reused by this session. On write error or
    /// cancellation, discard the connection per the [`Session`] contract.
    ///
    /// # Buffer limits
    ///
    /// Ensure the declaration fits the configured protocol batch. The current
    /// codec can skip an oversized message without returning an error; no
    /// fragmentation is provided.
    pub async fn undeclare(self) -> core::result::Result<(), SessionError> {
        let msg = Declare {
            body: DeclareBody::UndeclareToken(UndeclareToken {
                id: self.id,
                ..Default::default()
            }),
            ..Default::default()
        };

        self.session
            .driver
            .tx()
            .await
            .send(core::iter::once(NetworkMessage {
                reliability: Reliability::default(),
                qos: QoS::default(),
                body: NetworkBody::Declare(msg),
            }))
            .await?;

        Ok(())
    }
}

impl<'transport, 'resources: 'transport, Config> Session<'transport, 'resources, Config>
where
    Config: ZSessionConfig,
{
    /// Announce a liveliness token for `ke`.
    ///
    /// The token stays declared until the returned [`Token`] is undeclared or
    /// the session ends; dropping the handle does not withdraw it. A failed
    /// send consumes the identifier without declaring anything; per the
    /// [`Session`] contract, a write error requires discarding the connection.
    ///
    /// # Buffer limits
    ///
    /// Ensure the declaration frame fits the configured protocol batch,
    /// including key and framing. The current codec can skip an oversized
    /// message without returning an error; no fragmentation is provided.
    pub async fn declare_token(
        &self,
        ke: &keyexpr,
    ) -> core::result::Result<Token<'_, 'transport, 'resources, Config>, SessionError> {
        let mut state = self.state().await;
        let id = state.next();

        let msg = Declare {
            body: DeclareBody::DeclareToken(DeclareToken {
                id,
                wire_expr: WireExpr::from(ke),
            }),
            ..Default::default()
        };

        self.driver
            .tx()
            .await
            .send(core::iter::once(NetworkMessage {
                reliability: Reliability::default(),
                qos: QoS::default(),
                body: NetworkBody::Declare(msg),
            }))
            .await?;

        Ok(Token { session: self, id })
    }
}

#[cfg(test)]
mod tests {
    extern crate std;
    use super::*;
    use crate::{
        io::transport::{TransportLink, TransportLinkManager},
        platform::*,
    };
    use core::task::{Context, Poll, Waker};
    use std::{cell::RefCell, rc::Rc};
    use zenoh_sansio::{Transport, ZTransportRx};

    /// Records every written frame; reads never complete (the driver is not run).
    #[derive(Default)]
    struct Capture {
        written: RefCell<std::vec::Vec<std::vec::Vec<u8>>>,
    }
    struct Link {
        capture: Rc<Capture>,
    }
    struct Half {
        capture: Rc<Capture>,
    }
    impl ZLinkInfo for Link {
        fn mtu(&self) -> u16 {
            64
        }
        fn is_streamed(&self) -> bool {
            false
        }
    }
    impl ZLinkInfo for Half {
        fn mtu(&self) -> u16 {
            64
        }
        fn is_streamed(&self) -> bool {
            false
        }
    }
    impl ZLinkTx for Link {
        async fn write_all(&mut self, _: &[u8]) -> Result<(), LinkError> {
            unreachable!("the session writes through the split halves")
        }
    }
    impl ZLinkTx for Half {
        async fn write_all(&mut self, bytes: &[u8]) -> Result<(), LinkError> {
            self.capture.written.borrow_mut().push(bytes.to_vec());
            Ok(())
        }
    }
    impl ZLinkRx for Link {
        async fn read(&mut self, _: &mut [u8]) -> Result<usize, LinkError> {
            core::future::pending().await
        }
        async fn read_exact(&mut self, _: &mut [u8]) -> Result<(), LinkError> {
            core::future::pending().await
        }
    }
    impl ZLinkRx for Half {
        async fn read(&mut self, _: &mut [u8]) -> Result<usize, LinkError> {
            core::future::pending().await
        }
        async fn read_exact(&mut self, _: &mut [u8]) -> Result<(), LinkError> {
            core::future::pending().await
        }
    }
    impl ZLink for Link {
        type Tx<'a>
            = Half
        where
            Self: 'a;
        type Rx<'a>
            = Half
        where
            Self: 'a;
        fn split(&mut self) -> (Half, Half) {
            (
                Half {
                    capture: self.capture.clone(),
                },
                Half {
                    capture: self.capture.clone(),
                },
            )
        }
    }

    /// Never opens a connection; the session under test borrows its link directly.
    #[derive(Default)]
    struct Manager;
    impl ZLinkManager for Manager {
        type Link<'a>
            = Link
        where
            Self: 'a;
        async fn connect(&self, _: Endpoint<'_>) -> Result<Link, LinkError> {
            Err(LinkError::CouldNotConnect)
        }
        async fn listen(&self, _: Endpoint<'_>) -> Result<Link, LinkError> {
            Err(LinkError::CouldNotListen)
        }
    }

    struct Config;
    impl ZSessionConfig for Config {
        type Buff = [u8; 64];
        type LinkManager = Manager;
        type SubCallbacks<'transport> = crate::session::FixedCapacitySubCallbacks<'transport, 2>;
        type GetCallbacks<'transport> = crate::session::FixedCapacityGetCallbacks<'transport, 2>;
        type QueryableCallbacks<'transport, 'resources>
            = crate::session::FixedCapacityQueryableCallbacks<'transport, 'resources, Self, 2>
        where
            Self: 'resources,
            'resources: 'transport;
        fn transports(&self) -> &TransportLinkManager<Manager> {
            unreachable!()
        }
        fn buff(&self) -> Self::Buff {
            [0; 64]
        }
    }

    /// Polls an always-ready future; the operations under test never wait.
    fn drive<F: core::future::Future>(future: F) -> F::Output {
        let mut future = core::pin::pin!(future);
        let mut attempts = 0;
        loop {
            match future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
            {
                Poll::Ready(output) => return output,
                Poll::Pending => {
                    attempts += 1;
                    assert!(attempts < 100, "operation did not complete");
                }
            }
        }
    }

    /// One decoded token declaration, with owned fields.
    #[derive(Debug, PartialEq)]
    enum Declared {
        Declare(u32, std::string::String),
        Undeclare(u32, Option<std::string::String>),
    }

    /// Decodes every captured frame into owned declaration records.
    fn decoded(capture: &Capture) -> std::vec::Vec<Declared> {
        let mut codec = Transport::builder([0; 64]).codec();
        let mut messages = std::vec::Vec::new();
        for frame in capture.written.borrow().iter() {
            codec.rx.decode_raw(frame).unwrap();
            for (message, _) in codec.rx.flush() {
                messages.push(match message.body {
                    NetworkBody::Declare(Declare {
                        body: DeclareBody::DeclareToken(DeclareToken { id, wire_expr }),
                        ..
                    }) => Declared::Declare(id, std::string::ToString::to_string(wire_expr.suffix)),
                    NetworkBody::Declare(Declare {
                        body: DeclareBody::UndeclareToken(UndeclareToken { id, wire_expr }),
                        ..
                    }) => Declared::Undeclare(
                        id,
                        wire_expr.map(|expr| std::string::ToString::to_string(expr.suffix)),
                    ),
                    other => panic!("unexpected message: {other:?}"),
                });
            }
        }
        messages
    }

    #[test]
    fn declare_and_undeclare_tokens_write_the_matching_wire_messages() {
        let capture = Rc::new(Capture::default());
        let mut transport = TransportLink::new(
            Link {
                capture: Rc::clone(&capture),
            },
            Transport::builder([0; 64]).codec(),
        );
        let session: Session<'_, '_, Config> = Session::new(&mut transport);

        let key = keyexpr::new("alive/ns/item").unwrap();
        let first = drive(session.declare_token(key)).unwrap();
        let second = drive(session.declare_token(key)).unwrap();
        assert_eq!(first.id(), 0);
        assert_eq!(second.id(), 1);

        drive(second.undeclare()).unwrap();
        drive(first.undeclare()).unwrap();

        assert_eq!(
            decoded(&capture),
            std::vec![
                Declared::Declare(0, "alive/ns/item".into()),
                Declared::Declare(1, "alive/ns/item".into()),
                Declared::Undeclare(1, None),
                Declared::Undeclare(0, None),
            ]
        );
    }
}
