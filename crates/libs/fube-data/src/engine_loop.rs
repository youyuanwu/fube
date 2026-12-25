//! Single-owner ordering, publication and physical shutdown.
use super::*;

pub(super) struct Inbox {
    pub(super) incoming: Incoming,
    pub(super) commands: mpsc::Receiver<AuthorizedCommand>,
    pub(super) writes: mpsc::Receiver<Submit>,
    pub(super) acks: mpsc::Receiver<ApplyAck>,
    pub(super) stop: watch::Receiver<Option<ReplicatorState>>,
}

impl Owner {
    pub(super) async fn run(&mut self, mut inbox: Inbox) -> Result<()> {
        let mut retry = interval(self.settings.retry);
        retry.set_missed_tick_behavior(MissedTickBehavior::Skip);
        while !self.shared.stopped.load(Ordering::Acquire) && self.fault.is_none() {
            let Some(event) = self.next_event(&mut inbox, &mut retry).await else {
                break;
            };
            if let Event::Replies(replies) = event {
                for (send, outcome) in replies {
                    send(outcome);
                }
                continue;
            }
            // Stop/Abort and successful publication have one linearization
            // boundary. No provider future is constructed or polled under it.
            let shared = self.shared.clone();
            let replies = ReplyFlush::new();
            let _admission = shared.admission.lock().unwrap();
            if shared.stopped.load(Ordering::Acquire) {
                break;
            }
            #[cfg(any(test, feature = "test-hooks"))]
            let wrote = matches!(&event, Event::Write(write) if write.access.is_none())
                || matches!(&event, Event::WriteChecked(_));

            self.process_event(event);
            if self.fault.is_none() {
                if let Err(error) = self.advance() {
                    self.fail(error);
                }
            }
            self.publish();
            drop(_admission);
            #[cfg(any(test, feature = "test-hooks"))]
            if wrote {
                if let Some((entered, release)) =
                    self.shared.write_reply_pause.lock().unwrap().take()
                {
                    let _ = entered.send(());
                    release
                        .recv_timeout(std::time::Duration::from_secs(2))
                        .expect("write reply probe released");
                }
            }

            self.after_publication(replies);
        }
        self.shutdown(&mut inbox).await
    }

    async fn next_event(
        &mut self,
        inbox: &mut Inbox,
        retry: &mut tokio::time::Interval,
    ) -> Option<Event> {
        let Inbox {
            incoming,
            commands,
            writes,
            acks,
            stop,
        } = inbox;
        let deadline = self
            .control
            .iter()
            .map(|control| control.started)
            .chain(self.delivery.oldest_pending())
            .min()
            .map(|started| started + self.settings.callback_timeout)
            .into_iter()
            .chain(self.active_primary_epoch().and_then(|_| {
                self.primary
                    .retry_at(&self.queue, self.provider.as_ref().unwrap().has_replay())
            }))
            .min();
        let cancellation = self
            .control
            .as_ref()
            .map(|control| control.cancellation.clone());
        let event = tokio::select! {
            biased;

            _ = stop.changed() => return None,
            replies = self.replies.ready() => Event::Replies(replies),
            _ = self.shared.disposal.changed(),
                if !self.removals.is_empty() || !self.configurations.is_empty() ||
                    self.control.as_ref().is_some_and(Control::waiting_for_disposal) => Event::Cleanup,
            _ = async {
                if let Some(deadline) = deadline { tokio::time::sleep_until(deadline).await; }
                else { std::future::pending::<()>().await; }
            } => Event::Deadline,
            _ = async {
                if let Some(cancellation) = cancellation { cancellation.cancelled().await; }
                else { std::future::pending::<()>().await; }
            } => Event::Deadline,
            _ = self.primary.catch_up_cancelled() => Event::Deadline,
            Some(ack) = acks.recv() => Event::Ack(ack),
            _ = self.delivery.capacity_available(&self.shared) => Event::DeliveryReady,
            Some(command) = commands.recv() => Event::Command(command),

            result = self.jobs.next(), if self.jobs.len() != 0 => Event::Job(result),
            _ = async {
                let stream = self.shared.streams.lock().unwrap().replication.clone();
                stream.reader_requested().await;
            }, if self.secondary.as_ref().is_some_and(|secondary|
                !secondary.replication.dispatched_through(self.queue.progress().received)
            ) => Event::DeliveryReady,
            Some((packet, source)) = incoming.recv_bound() => Event::Packet(packet, source),
            result = std::future::poll_fn(|cx| {
                let mut calls = self.shared.prequeue_calls.lock().unwrap();
                let before = calls.len();
                let mut outcome = Ok(());
                calls.retain_mut(|call| match std::future::Future::poll(std::pin::Pin::new(call), cx) {
                    std::task::Poll::Pending => true,
                    std::task::Poll::Ready(result) => {
                        if let Err(error) = result { outcome = Err(error); }
                        false
                    }
                });
                if calls.len() == before {
                    std::task::Poll::Pending
                } else {
                    std::task::Poll::Ready(outcome)
                }
            }) => Event::Prequeue(result),
            _ = self.shared.prequeue_changed.notified() => Event::Prequeue(Ok(())),
            result = self.access_jobs.join_next(), if !self.access_jobs.is_empty() => Event::WriteChecked(result),
            Some(write) = writes.recv(), if self.access_jobs.is_empty() => Event::Write(write),
            _ = retry.tick() => Event::Retry,
        };

        Some(event)
    }

    fn process_event(&mut self, event: Event) {
        match event {
            Event::Replies(_) => unreachable!(),
            Event::Prequeue(result) => {
                if let Err(error) = result {
                    self.fail(error);
                }
            }
            Event::Cleanup | Event::Deadline | Event::DeliveryReady => {}
            Event::Ack(ack) => {
                if let Err(error) = self.apply_ack(ack) {
                    self.fail(error);
                }
            }
            Event::Command(command) => self.command(command),

            Event::Job(Ok(completion)) => self.job_done(completion),
            Event::Job(Err(error)) => self.fail(error),
            Event::Packet(packet, source) => self.packet(packet, source),
            Event::Write(mut write) => {
                if let Some((partition, permit)) = write.access.take() {
                    let shared = self.shared.clone();

                    let mut call = self.jobs.enroll(permit, async move {
                        #[cfg(any(test, feature = "test-hooks"))]
                        if let Some((entered, release)) =
                            shared.write_assignment_pause.lock().unwrap().take()
                        {
                            let _ = entered.send(());
                            release
                                .recv_timeout(std::time::Duration::from_secs(2))
                                .expect("assignment gate released");
                        }
                        let _ = &shared;
                        partition.check_write_access()
                    });
                    self.access_jobs.spawn(async move {
                        let result = (&mut call).await;
                        (write, result)
                    });
                } else {
                    self.submit(write);
                }
            }
            Event::WriteChecked(Some(Ok((mut write, result)))) => {
                if let Err(error) = result {
                    let _ = write.reply.take().unwrap().send(Err(error));
                } else {
                    self.submit(write);
                }
            }
            Event::WriteChecked(Some(Err(_))) => {
                self.fail(Error::Protocol("partition callback panicked"))
            }
            Event::WriteChecked(None) => {}
            Event::Retry => {
                if let Some(secondary) = &mut self.secondary {
                    secondary.retry_ack();
                }
            }
        }
    }

    fn after_publication(&mut self, replies: ReplyFlush) {
        let published_at = self.primary.needs_rearm().then(std::time::Instant::now);

        replies.publish(&mut self.replies);
        self.jobs.publish(self.fault.is_none());
        if let Some(published_at) = published_at {
            // Start cooldown only after payload/charge disposal, fanout,
            // publication, AND the producer admission mutex are released.
            let retry_at = self.primary.rearm_replay(self.settings.retry);
            let _ = self.shared.events.send(
                crate::extensions::ReplicationEvent::ReplayRetryScheduled {
                    sequence_number: self.queue.progress().assigned,
                    published_at,
                    retry_at: retry_at.into_std(),
                },
            );
        }
    }

    async fn shutdown(&mut self, inbox: &mut Inbox) -> Result<()> {
        let Inbox {
            stop,
            commands,
            writes,
            ..
        } = inbox;
        let prequeue = {
            let _admission = self.shared.admission.lock().unwrap();
            if let Some(state) = *stop.borrow_and_update() {
                self.state = state;
            }
            self.shared.stopped.store(true, Ordering::Release);
            self.shared.revision.fetch_add(1, Ordering::AcqRel);
            std::mem::take(&mut *self.shared.prequeue_calls.lock().unwrap())
        };
        if self.fault.is_some() {
            let fault = fube_core::FaultType::Transient;
            let notification = self
                .host
                .as_ref()
                .map(|host| host.health.report_fault(fault));
            #[cfg(test)]
            let notification = notification.or_else(|| {
                self.fixture_control
                    .as_ref()
                    .map(|view| view.report_fault(fault))
            });
            if let Some(notification) = notification {
                // Poll notification first to install the runtime-owned retry
                // stage even when Close/Abort has already requested shutdown.
                // Never wait for our own native disposal to release a receipt.
                tokio::select! {
                    biased;
                    _ = notification => {},
                    _ = async {
                        if stop.borrow_and_update().is_none() {
                            let _ = stop.changed().await;
                        }
                    } => {},
                }
            }
        }
        if let Some(control) = &self.control {
            control.cancellation.cancel();
        }
        if let Some(sender) = &self.context_sender {
            sender.cancel();
        }
        for peer in self.primary.replicas.sessions_mut() {
            if let Some(build) = &mut peer.build {
                build.cancel();
            }
        }

        self.jobs.publish(false);
        let prequeue_dispositions: Vec<_> = prequeue.iter().map(OwnedCall::disposition).collect();
        for record in &prequeue_dispositions {
            record.cancel();
        }
        drop(prequeue);

        self.jobs.drain(&mut self.access_jobs).await;
        for record in prequeue_dispositions {
            record.wait().await;
        }

        self.replies.drain().await;
        self.delivery.finish_dispatch();
        let error = self.fault.clone().unwrap_or(Error::Closed);
        self.primary.cancel_pending(error.clone());
        if let Some(control) = self.control.take() {
            control.fail(error.clone());
        }
        for (_, reply) in self.initial_replies.drain(..) {
            let _ = reply.send(Err(error.clone()));
        }
        for waiter in self.removals.drain(..).chain(self.configurations.drain(..)) {
            waiter.disposal.wait().await?;
            let _ = waiter.reply.send(Err(error.clone()));
        }
        for peer in self.primary.replicas.sessions_mut() {
            if let Some(build) = peer.build.as_mut() {
                build.fail(error.clone());
            }
        }
        // Close before draining so no producer can refill these queues.
        commands.close();
        writes.close();
        while commands.try_recv().is_ok() {}
        while writes.try_recv().is_ok() {}
        self.charges.clear();
        self.delivery.clear_pending();
        self.secondary = None;
        self.copy_charges.clear();
        self.queue
            .reset(self.queue.progress().applied)
            .expect("an applied boundary is an initialized LSN");
        self.dispose_provider_resources().await?;
        self.transport.request_stop();
        if self.fault.is_none() {
            self.state.finish_shutdown()?;
        }
        self.publish();
        Ok(())
    }

    pub(super) async fn dispose_provider_resources(&mut self) -> Result<()> {
        let resources = (
            self.provider.take(),
            self.primary.replicas.take_sessions(),
            self.shared.partition.lock().unwrap().take(),
            self.context_sender.take(),
        );
        let partition_disposal = resources
            .2
            .as_ref()
            .map(|partition| partition.disposal_receipt());
        let cleanup = {
            let mut cleanup = self.shared.shutdown_cleanup.lock().unwrap();
            cleanup.0 = true;
            cleanup.1.take()
        };
        let receipt = if let Some(cleanup) = cleanup {
            cleanup.dispose(resources)
        } else {
            match self
                .shared
                .execution
                .reserve_cleanup(std::time::Duration::from_millis(250))
            {
                Ok(permit) => permit.dispose(resources),
                Err(error) => {
                    self.shared.execution.retire();
                    // Every actual user resource is already managed and
                    // retains its reserved release entry on full64 overload.
                    drop(resources);
                    return Err(error);
                }
            }
        };
        receipt.wait().await?;
        if let Some(disposal) = partition_disposal {
            disposal.wait().await?;
        }
        Ok(())
    }
}
