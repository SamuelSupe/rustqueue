use super::*;
use crate::topic::index::MetadataReservation;

impl Broker {
    pub(super) fn reserve_message_metadata(
        &self,
        messages: usize,
    ) -> Result<MetadataReservation, BrokerError> {
        if let Some(reservation) = self.inner.message_index_cache.try_reserve(messages) {
            return Ok(reservation);
        }
        let _spill = self.inner.metadata_spill.lock();
        loop {
            let observed = self.inner.message_index_cache.change_epoch();
            if let Some(reservation) = self.inner.message_index_cache.try_reserve(messages) {
                return Ok(reservation);
            }
            let retired: Vec<_> = self.inner.retired_topics.lock().values().cloned().collect();
            let mut progressed = false;
            for topic in retired {
                if topic.state.lock().release_active_metadata() > 0 {
                    progressed = true;
                }
            }
            if progressed {
                if let Some(reservation) = self.inner.message_index_cache.try_reserve(messages) {
                    return Ok(reservation);
                }
            }
            let mut topics: Vec<_> = self.inner.topics.read().values().cloned().collect();
            // Publishers can change a tail between comparisons. Snapshot each
            // key once so sorting has a consistent order and takes one lock per Topic.
            topics.sort_by_cached_key(|topic| {
                std::cmp::Reverse(topic.state.lock().active_metadata_count())
            });
            for topic in topics {
                let _commit_gate = topic.commit_gate.lock();
                let (spilled, visibility_advanced) = {
                    let mut state = topic.state.lock();
                    let deliverable_before = state.deliverable_position();
                    let spilled = state.spill_message_metadata()?;
                    (spilled, state.deliverable_position() > deliverable_before)
                };
                if visibility_advanced {
                    topic.signal();
                }
                if spilled > 0 {
                    progressed = true;
                }
                if let Some(reservation) = self.inner.message_index_cache.try_reserve(messages) {
                    return Ok(reservation);
                }
            }
            if !progressed {
                self.inner.message_index_cache.wait_for_change(observed);
            }
        }
    }
}
