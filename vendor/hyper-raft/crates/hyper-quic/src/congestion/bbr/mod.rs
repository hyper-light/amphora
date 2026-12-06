use std::any::Any;
use std::fmt::Debug;

use rand::{RngExt, SeedableRng};
use rand_pcg::Pcg32;

use crate::congestion::bbr::min_max::MinMax;
use crate::congestion::{ControllerMetrics, RateSample};
use crate::connection::RttEstimator;
use crate::{Duration, Instant, float};

use super::{Controller, initial_window};

mod min_max;

/// Experimental! Use at your own risk.
///
/// Aims for reduced buffer bloat and improved performance over high bandwidth-delay product networks.
/// Based on google's quiche implementation <https://source.chromium.org/chromium/chromium/src/+/master:net/third_party/quiche/src/quic/core/congestion_control/bbr_sender.cc>
/// of BBR <https://datatracker.ietf.org/doc/html/draft-cardwell-iccrg-bbr-congestion-control>.
/// More discussion and links at <https://groups.google.com/g/bbr-dev>.
///
/// Its bandwidth is the windowed maximum of the path's delivery-rate samples
/// (draft-cheng-iccrg-delivery-rate-estimation, [`RateSample`]), as Chromium's `BandwidthSampler`
/// gives its BBR, and its least round trip theirs (`VENDORED.md` §30). Its ProbeBW is BBRv3's
/// (draft-ietf-ccwg-bbr), its climb bounded by BBRv3's headroom (`update_probe_bw_phase`).
#[derive(Debug, Clone)]
pub struct Bbr {
    config: BbrConfig,
    current_mtu: u64,
    /// The most a delivery-rate sample measured in the last ten round trips, bytes a second
    /// (Chromium's `max_bandwidth_`, its window `kBandwidthWindowSize`)
    max_bandwidth: MinMax,
    /// The bytes the acknowledgement being processed acknowledged
    acked_in_ack: u64,
    /// The delivery-rate sample of the acknowledgement being processed, taken into the model in
    /// `on_end_acks`, after the round trip it may begin
    sample: Option<RateSample>,
    /// Whether the last sample was of a phase the application limited (Chromium's
    /// `last_sample_is_app_limited_`)
    last_sample_app_limited: bool,
    acked_bytes: u64,
    mode: Mode,
    loss_state: LossState,
    recovery_state: RecoveryState,
    recovery_window: u64,
    is_at_full_bandwidth: bool,
    pacing_gain: f32,
    high_gain: f32,
    drain_gain: f32,
    cwnd_gain: f32,
    high_cwnd_gain: f32,
    /// When ProbeBW's descent last began, its probe wait timed from it (BBRv3's `BBR.cycle_stamp`)
    cycle_stamp: Option<Instant>,
    /// Round trips since ProbeBW's descent began, from a draw of 0 or 1 (`BBR.rounds_since_bw_probe`)
    rounds_since_bw_probe: u64,
    /// How long ProbeBW waits from its descent before it probes again (`BBR.bw_probe_wait`)
    bw_probe_wait: Duration,
    init_cwnd: u64,
    min_cwnd: u64,
    exit_probe_rtt_at: Option<Instant>,
    /// When the minimum round trip held now was sampled: it expires ten seconds after.
    min_rtt_timestamp: Option<Instant>,
    min_rtt: Duration,
    exiting_quiescence: bool,
    pacing_rate: u64,
    max_acked_packet_number: u64,
    max_sent_packet_number: u64,
    end_recovery_at_packet_number: u64,
    cwnd: u64,
    current_round_trip_end_packet_number: u64,
    round_count: u64,
    /// The bytes acknowledged since the round trip under way began, and over the last whole one:
    /// what the path delivered in its latest round, the least a recovery window holds
    /// (`calculate_recovery_window`)
    delivered_in_round: u64,
    delivered_last_round: u64,
    bw_at_last_round: u64,
    round_wo_bw_gain: u64,
    ack_aggregation: AckAggregationState,
    random_number_generator: Pcg32,
}

impl Bbr {
    /// Construct a state using the given `config`, its waits between bandwidth probes drawn at
    /// random
    pub fn new(config: BbrConfig, current_mtu: u16) -> Self {
        Self::seeded(config, current_mtu, rand::rng().random())
    }

    /// [`Bbr::new`] with its waits between bandwidth probes (`BBRPickProbeWait`) drawn from
    /// `seed`: a connection seeds it from its own seed, so a run seeded whole replays whole. Paced
    /// at its model's rate, when ProbeBW probes moves what it sends.
    pub fn seeded(config: BbrConfig, current_mtu: u16, seed: u64) -> Self {
        let window = config
            .initial_window
            .unwrap_or_else(|| initial_window(current_mtu.into()));
        Self {
            config,
            current_mtu: current_mtu as u64,
            max_bandwidth: MinMax::default(),
            acked_in_ack: 0,
            sample: None,
            last_sample_app_limited: false,
            acked_bytes: 0,
            mode: Mode::Startup,
            loss_state: Default::default(),
            recovery_state: RecoveryState::NotInRecovery,
            recovery_window: 0,
            is_at_full_bandwidth: false,
            pacing_gain: K_DEFAULT_HIGH_GAIN,
            high_gain: K_DEFAULT_HIGH_GAIN,
            drain_gain: 1.0 / K_DEFAULT_HIGH_GAIN,
            cwnd_gain: K_DEFAULT_HIGH_GAIN,
            high_cwnd_gain: K_DEFAULT_HIGH_GAIN,
            cycle_stamp: None,
            rounds_since_bw_probe: 0,
            bw_probe_wait: BW_PROBE_WAIT_LEAST,
            init_cwnd: window,
            min_cwnd: calculate_min_window(current_mtu as u64),
            exit_probe_rtt_at: None,
            min_rtt_timestamp: None,
            min_rtt: Default::default(),
            exiting_quiescence: false,
            pacing_rate: 0,
            max_acked_packet_number: 0,
            max_sent_packet_number: 0,
            end_recovery_at_packet_number: 0,
            cwnd: window,
            current_round_trip_end_packet_number: 0,
            round_count: 0,
            delivered_in_round: 0,
            delivered_last_round: 0,
            bw_at_last_round: 0,
            round_wo_bw_gain: 0,
            ack_aggregation: AckAggregationState::default(),
            random_number_generator: Pcg32::seed_from_u64(seed),
        }
    }

    fn enter_startup_mode(&mut self) {
        self.mode = Mode::Startup;
        self.pacing_gain = self.high_gain;
        self.cwnd_gain = self.high_cwnd_gain;
    }

    /// ProbeBW begins with its descent (BBRv3's `BBREnterProbeBW`, draft-ietf-ccwg-bbr), which
    /// cruises at the first acknowledgement that finds nothing queued.
    fn enter_probe_bandwidth_mode(&mut self, now: Instant) {
        self.start_probe_bw(ProbeBw::Down, now);
    }

    /// ProbeBW's `phase` begins at `now` (draft-ietf-ccwg-bbr, `BBRStartProbeBW_DOWN`, `_CRUISE`,
    /// `_REFILL`, `_UP`): its gains; the descent draws when the next probe is due and starts its
    /// clock, and the refill starts a round trip.
    fn start_probe_bw(&mut self, phase: ProbeBw, now: Instant) {
        self.mode = Mode::ProbeBw(phase);
        (self.pacing_gain, self.cwnd_gain) = phase.gains();
        match phase {
            ProbeBw::Down => {
                self.pick_probe_wait();
                self.cycle_stamp = Some(now);
            }
            ProbeBw::Refill => self.start_round(),
            ProbeBw::Cruise | ProbeBw::Up { .. } => {}
        }
    }

    /// The round trip under way ends with the packets sent so far (`BBRStartRound`)
    fn start_round(&mut self) {
        self.current_round_trip_end_packet_number = self.max_sent_packet_number;
    }

    /// When the next probe is due (`BBRPickProbeWait`): 0 or 1 round trips already counted, and
    /// 2 seconds and a draw of up to 1 more, so flows that share a bottleneck don't probe together
    fn pick_probe_wait(&mut self) {
        self.rounds_since_bw_probe = self.random_number_generator.random_range(0..=1);
        let spread = Duration::try_from_secs_f64(self.random_number_generator.random::<f64>())
            .unwrap_or_default();
        self.bw_probe_wait = BW_PROBE_WAIT_LEAST.saturating_add(spread);
    }

    /// Whether the descent or the cruise should probe now (`BBRIsTimeToProbeBW`): its wait is up,
    /// or as many round trips have passed as a Reno flow takes to grow its window by the bytes BBR
    /// keeps in flight, a packet a round trip, at most [`BW_PROBE_MAX_ROUNDS`]
    /// (`BBRIsRenoCoexistenceProbeTime`, its target in flight `BBRTargetInflight`)
    fn is_time_to_probe_bw(&self, now: Instant) -> bool {
        let waited = self
            .cycle_stamp
            .is_some_and(|stamp| now.saturating_duration_since(stamp) > self.bw_probe_wait);
        let reno_rounds = self
            .get_target_cwnd(1.0)
            .min(self.cwnd)
            .checked_div(self.current_mtu)
            .unwrap_or(BW_PROBE_MAX_ROUNDS)
            .min(BW_PROBE_MAX_ROUNDS);
        waited || self.rounds_since_bw_probe >= reno_rounds
    }

    /// ProbeBW's phase after an acknowledgement (`BBRUpdateProbeBWCyclePhase`): the descent and
    /// the cruise refill once a probe is due; the descent cruises once what it has in flight is
    /// no more than the bandwidth-delay product, nothing left queued (`BBRIsTimeToCruise`, its
    /// headroom unbounded without a loss-learned `inflight_longterm`); the refill climbs after a
    /// round trip; and the climb descends once it is done ([`Bbr::is_time_to_go_down`]).
    ///
    /// The draft's climb lasts a least round trip and until it has 1.25 times the product in
    /// flight (draft-cardwell-iccrg-bbr-congestion-control-02 §4.3.3.6, "Estimated queue"; Linux
    /// `tcp_bbr.c` BBRv3, `is_queuing`), a queue of a quarter of the product at a full bottleneck,
    /// which every flow through it waits behind: votes behind a bulk flood on the same link waited
    /// 0.50 to 0.54 ms more on a 2 ms path, twice a window of 100 (Amphora S14.5.1). Ended once it
    /// has added `BBR.Headroom` of the product, the free space BBRv3 leaves in the bottleneck's
    /// buffer for cross traffic (draft-ietf-ccwg-bbr), it queues no more than that; still paced
    /// at 1.25, its delivery-rate samples measure up to 1.15 times the estimate a probe, and its
    /// probe is the same over a standing queue cross traffic keeps, measured from where it began.
    fn update_probe_bw_phase(
        &mut self,
        phase: ProbeBw,
        now: Instant,
        in_flight: u64,
        is_round_start: bool,
    ) {
        match phase {
            ProbeBw::Down | ProbeBw::Cruise if self.is_time_to_probe_bw(now) => {
                self.start_probe_bw(ProbeBw::Refill, now);
            }
            ProbeBw::Down if in_flight <= self.get_target_cwnd(1.0) => {
                self.start_probe_bw(ProbeBw::Cruise, now);
            }
            ProbeBw::Refill if is_round_start => {
                let climb = ProbeBw::Up {
                    from: in_flight,
                    round: self.round_count,
                };
                self.start_probe_bw(climb, now);
            }
            ProbeBw::Up { from, round } if self.is_time_to_go_down(from, round, in_flight) => {
                self.start_probe_bw(ProbeBw::Down, now);
            }
            ProbeBw::Down | ProbeBw::Cruise | ProbeBw::Refill | ProbeBw::Up { .. } => {}
        }
    }

    /// Whether ProbeBW's climb, begun with `from` bytes in flight in round `round`, is done
    /// (`BBRIsTimeToGoDown`): it has added the headroom ([`Bbr::probe_headroom`]) in flight; or
    /// it lost a packet, past which BBRv3 bounds its next climbs (its loss-learned
    /// `inflight_longterm`, not modelled here) and here ends this one, as BBRv1's cycle moved on at
    /// a loss; or its last delivery-rate sample was of a phase the application limited, which sent
    /// nothing at the climb's gain to measure; or it has climbed for [`PROBE_UP_ROUNDS`] round
    /// trips, whatever held it under its pacing rate (its window, the peer's flow control).
    fn is_time_to_go_down(&self, from: u64, round: u64, in_flight: u64) -> bool {
        in_flight.saturating_sub(from) > self.probe_headroom()
            || self.loss_state.has_losses()
            || self.last_sample_app_limited
            || self.round_count.saturating_sub(round) >= PROBE_UP_ROUNDS
    }

    /// What ProbeBW's climb adds in flight before it is done: `BBR.Headroom` of the
    /// bandwidth-delay product, and no less than a datagram, the least a climb can add; never the
    /// window's floor of four datagrams ([`calculate_min_window`]), which on a path whose product
    /// is a few datagrams, or whose datagrams are jumbo, is more than the climb's window lets it add.
    fn probe_headroom(&self) -> u64 {
        self.bdp_by(HEADROOM).max(self.current_mtu)
    }

    fn update_recovery_state(&mut self, is_round_start: bool) {
        // Exit recovery when there are no losses for a round.
        if self.loss_state.has_losses() {
            self.end_recovery_at_packet_number = self.max_sent_packet_number;
        }
        match self.recovery_state {
            // Enter conservation on the first loss.
            RecoveryState::NotInRecovery if self.loss_state.has_losses() => {
                self.recovery_state = RecoveryState::Conservation;
                // This will cause the |recovery_window| to be set to the
                // correct value in CalculateRecoveryWindow().
                self.recovery_window = 0;
                // Since the conservation phase is meant to be lasting for a whole
                // round, extend the current round as if it were started right now.
                self.current_round_trip_end_packet_number = self.max_sent_packet_number;
            }
            RecoveryState::Growth | RecoveryState::Conservation => {
                if self.recovery_state == RecoveryState::Conservation && is_round_start {
                    self.recovery_state = RecoveryState::Growth;
                }
                // Exit recovery if appropriate.
                if !self.loss_state.has_losses()
                    && self.max_acked_packet_number > self.end_recovery_at_packet_number
                {
                    self.recovery_state = RecoveryState::NotInRecovery;
                }
            }
            _ => {}
        }
    }

    fn maybe_exit_startup_or_drain(&mut self, now: Instant, in_flight: u64) {
        if self.mode == Mode::Startup && self.is_at_full_bandwidth {
            self.mode = Mode::Drain;
            self.pacing_gain = self.drain_gain;
            self.cwnd_gain = self.high_cwnd_gain;
        }
        if self.mode == Mode::Drain && in_flight <= self.get_target_cwnd(1.0) {
            self.enter_probe_bandwidth_mode(now);
        }
    }

    /// Whether the minimum round trip held now is older than ten seconds (Chromium's
    /// `kMinRttExpiry`), timed from when it was sampled, as Chromium's `min_rtt_timestamp_` is. The
    /// port timed it from when ProbeRtt last began and, before any had, called it expired: every
    /// connection entered ProbeRtt, its window four datagrams, at its first acknowledgement not
    /// app-limited, and stayed 200 ms. A sample of a phase the application limited does not
    /// expire it: such a sender keeps no queue of its own to drain (Chromium's option
    /// `probe_rtt_disabled_if_app_limited_`).
    fn is_min_rtt_expired(&self, now: Instant, app_limited: bool) -> bool {
        /// How long a minimum round trip stands before it is measured again (Chromium's value)
        const MIN_RTT_EXPIRY: Duration = Duration::from_secs(10);
        !app_limited
            && self
                .min_rtt_timestamp
                .is_some_and(|sampled| now.saturating_duration_since(sampled) > MIN_RTT_EXPIRY)
    }

    /// The acknowledgement's delivery-rate sample, taken into the model (Chromium's
    /// `UpdateBandwidthAndMinRtt`): its rate into the windowed maximum, unless it measured the
    /// application and is below it, and its round trip into the minimum, which is taken anew from
    /// the sample once it expires, so a path whose round trip grew is measured as it is now.
    /// Returns whether the minimum had expired.
    fn update_bandwidth_and_min_rtt(&mut self, now: Instant, sample: &RateSample) -> bool {
        self.last_sample_app_limited = sample.app_limited;
        if let Some(rate) = sample.rate
            && (!sample.app_limited || self.max_bandwidth.get() < rate)
        {
            self.max_bandwidth.update_max(self.round_count, rate);
        }
        if sample.rtt.is_zero() {
            return false;
        }
        let expired = self.is_min_rtt_expired(now, sample.app_limited);
        if expired || self.min_rtt.is_zero() || sample.rtt < self.min_rtt {
            self.min_rtt = sample.rtt;
            self.min_rtt_timestamp = Some(now);
        }
        expired
    }

    fn maybe_enter_or_exit_probe_rtt(
        &mut self,
        now: Instant,
        is_round_start: bool,
        bytes_in_flight: u64,
        min_rtt_expired: bool,
    ) {
        if min_rtt_expired && !self.exiting_quiescence && self.mode != Mode::ProbeRtt {
            self.mode = Mode::ProbeRtt;
            self.pacing_gain = 1.0;
            // Do not decide on the time to exit ProbeRtt until the
            // |bytes_in_flight| is at the target small value.
            self.exit_probe_rtt_at = None;
        }

        if self.mode == Mode::ProbeRtt {
            match self.exit_probe_rtt_at {
                None => {
                    // If the window has reached the appropriate size, schedule exiting
                    // ProbeRtt.  The CWND during ProbeRtt is
                    // kMinimumCongestionWindow, but we allow an extra packet since QUIC
                    // checks CWND before sending a packet.
                    if bytes_in_flight < self.get_probe_rtt_cwnd().saturating_add(self.current_mtu)
                    {
                        /// How long ProbeRtt lasts (upstream's value, from the BBR draft)
                        const K_PROBE_RTT_TIME: Duration = Duration::from_millis(200);
                        self.exit_probe_rtt_at = now.checked_add(K_PROBE_RTT_TIME);
                    }
                }
                Some(exit_time) if is_round_start && now >= exit_time => {
                    if !self.is_at_full_bandwidth {
                        self.enter_startup_mode();
                    } else {
                        self.enter_probe_bandwidth_mode(now);
                    }
                }
                Some(_) => {}
            }
        }

        self.exiting_quiescence = false;
    }

    /// `gain` times the bandwidth-delay product the model holds, in bytes: zero before it has a
    /// bandwidth sample
    fn bdp_by(&self, gain: f32) -> u64 {
        let bw = self.max_bandwidth.get();
        // Byte counts: saturating holds them at a size no connection reaches
        let bdp = u64::try_from(self.min_rtt.as_micros())
            .unwrap_or(u64::MAX)
            .saturating_mul(bw);
        float::saturating_u64((gain as f64 * bdp as f64) / 1_000_000f64)
    }

    fn get_target_cwnd(&self, gain: f32) -> u64 {
        let cwnd = self.bdp_by(gain);
        // BDP estimate will be zero if no bandwidth samples are available yet.
        if cwnd == 0 {
            return self.init_cwnd;
        }
        cwnd.max(self.min_cwnd)
    }

    fn get_probe_rtt_cwnd(&self) -> u64 {
        /// ProbeRTT's window as a fraction of the BDP (upstream's value, after Chromium's BBR)
        const K_MODERATE_PROBE_RTT_MULTIPLIER: f32 = 0.75;
        if PROBE_RTT_BASED_ON_BDP {
            return self.get_target_cwnd(K_MODERATE_PROBE_RTT_MULTIPLIER);
        }
        self.min_cwnd
    }

    fn calculate_pacing_rate(&mut self) {
        let bw = self.max_bandwidth.get();
        if bw == 0 {
            return;
        }
        let target_rate = float::saturating_u64(bw as f64 * self.pacing_gain as f64);
        if self.is_at_full_bandwidth {
            self.pacing_rate = target_rate;
            return;
        }

        // Pace at the rate of initial_window / RTT as soon as RTT measurements are
        // available.
        // With no RTT measured yet there is no rate
        if self.pacing_rate == 0
            && let Some(rate) = bw_from_delta(self.init_cwnd, self.min_rtt)
        {
            self.pacing_rate = rate;
            return;
        }

        // Do not decrease the pacing rate during startup.
        if self.pacing_rate < target_rate {
            self.pacing_rate = target_rate;
        }
    }

    fn calculate_cwnd(&mut self, bytes_acked: u64, excess_acked: u64) {
        if self.mode == Mode::ProbeRtt {
            return;
        }
        let mut target_window = self.get_target_cwnd(self.cwnd_gain);
        if self.is_at_full_bandwidth {
            // Add the max recently measured ack aggregation to CWND.
            target_window = target_window.saturating_add(self.ack_aggregation.max_ack_height.get());
        } else {
            // Add the most recent excess acked.  Because CWND never decreases in
            // STARTUP, this will automatically create a very localized max filter.
            target_window = target_window.saturating_add(excess_acked);
        }
        // Instead of immediately setting the target CWND as the new one, BBR grows
        // the CWND towards |target_window| by only increasing it |bytes_acked| at a
        // time.
        if self.is_at_full_bandwidth {
            self.cwnd = target_window.min(self.cwnd.saturating_add(bytes_acked));
        } else if self.cwnd < target_window || self.acked_bytes < self.init_cwnd {
            // If the connection is not yet out of startup phase, do not decrease the window; grow
            // it towards the target and no further. Chromium's `CalculateCongestionWindow` compares
            // the window with the target (`congestion_window_ < target_window`); the port compared
            // the gain (about 2.89) with the target in bytes, true of any target, so a sender that
            // stays in startup (one its peer's flow control holds is app-limited, and never sees
            // full bandwidth) grew its window by every byte acked, without end: a bus publisher's
            // reached 409 MB on a path of 72 µs, its lane bound to it holding seconds of bytes.
            // RFC 9002 §7.8: a window not used to its size is not grown.
            self.cwnd = self.cwnd.saturating_add(bytes_acked);
        }

        // Enforce the limits on the congestion window.
        if self.cwnd < self.min_cwnd {
            self.cwnd = self.min_cwnd;
        }
    }

    /// The window loss recovery holds the sender to (Chromium's `CalculateRecoveryWindow`): what
    /// it had in flight at the loss and what each acknowledgement frees, conserved for a round
    /// and grown as acknowledged after, and never below what the path delivered in its latest
    /// round trip. BBRv3 bounds its own loss response so (draft-ietf-ccwg-bbr-06 §5.5.10.3,
    /// `LossLowerBounds`: "`BBR.inflight_shortterm = max(BBR.inflight_latest, BBR.Beta *
    /// BBR.inflight_shortterm)`", `inflight_latest` "a 1-round-trip max of delivered volume of
    /// data"): a sender that keeps its window in flight delivers about its product a round, which
    /// conservation still cuts what it holds past toward; a sender the application limits had
    /// in flight, at the loss, what its last burst left, and conserved at that, its next burst
    /// waited for acknowledgements a round trip, every round trip a loss began recovery (focal's
    /// leader under 3% loss: hyper-raft `tests/replication.rs`, the uncoded commit's median 182
    /// to 208 ms where 166 to 172 floored, 163 loss-free).
    fn calculate_recovery_window(&mut self, bytes_acked: u64, bytes_lost: u64, in_flight: u64) {
        if !self.recovery_state.in_recovery() {
            return;
        }
        let latest = self.delivered_last_round.max(self.delivered_in_round);
        // Set up the initial recovery window.
        if self.recovery_window == 0 {
            self.recovery_window = self
                .min_cwnd
                .max(in_flight.saturating_add(bytes_acked))
                .max(latest);
            return;
        }

        // Remove losses from the recovery window, while accounting for a potential
        // integer underflow.
        if let Some(left) = self.recovery_window.checked_sub(bytes_lost) {
            self.recovery_window = left;
        } else {
            // k_max_segment_size = current_mtu
            self.recovery_window = self.current_mtu;
        }
        // In CONSERVATION mode, just subtracting losses is sufficient.  In GROWTH,
        // release additional |bytes_acked| to achieve a slow-start-like behavior.
        if self.recovery_state == RecoveryState::Growth {
            self.recovery_window = self.recovery_window.saturating_add(bytes_acked);
        }

        // Sanity checks.  Ensure that we always allow to send at least an MSS or
        // |bytes_acked| in response, whichever is larger.
        self.recovery_window = self
            .recovery_window
            .max(in_flight.saturating_add(bytes_acked))
            .max(self.min_cwnd)
            .max(latest);
    }

    /// <https://datatracker.ietf.org/doc/html/draft-cardwell-iccrg-bbr-congestion-control#section-4.3.2.2>
    fn check_if_full_bw_reached(&mut self, app_limited: bool) {
        if app_limited {
            return;
        }
        let target =
            float::saturating_u64(self.bw_at_last_round as f64 * K_STARTUP_GROWTH_TARGET as f64);
        let bw = self.max_bandwidth.get();
        if bw >= target {
            self.bw_at_last_round = bw;
            self.round_wo_bw_gain = 0;
            self.ack_aggregation.max_ack_height.reset();
            return;
        }

        self.round_wo_bw_gain = self.round_wo_bw_gain.saturating_add(1);
        if self.round_wo_bw_gain >= K_ROUND_TRIPS_WITHOUT_GROWTH_BEFORE_EXITING_STARTUP as u64
            || (self.recovery_state.in_recovery())
        {
            self.is_at_full_bandwidth = true;
        }
    }
}

impl Controller for Bbr {
    fn on_sent(&mut self, _now: Instant, _bytes: u64, last_packet_number: u64) {
        self.max_sent_packet_number = last_packet_number;
    }

    fn on_ack(
        &mut self,
        _now: Instant,
        _sent: Instant,
        bytes: u64,
        _app_limited: bool,
        _rtt: &RttEstimator,
    ) {
        self.acked_in_ack = self.acked_in_ack.saturating_add(bytes);
        self.acked_bytes = self.acked_bytes.saturating_add(bytes);
    }

    fn on_delivered(&mut self, _now: Instant, sample: &RateSample) {
        self.sample = Some(*sample);
    }

    fn on_end_acks(
        &mut self,
        now: Instant,
        in_flight: u64,
        _app_limited: bool,
        largest_packet_num_acked: Option<u64>,
    ) {
        let bytes_acked = core::mem::take(&mut self.acked_in_ack);
        if let Some(largest_acked_packet) = largest_packet_num_acked {
            self.max_acked_packet_number = largest_acked_packet;
        }

        // Chromium's order (`BbrSender::OnCongestionEvent`): the round trip the acknowledgement
        // may begin, the sample taken into the model, recovery, then ack aggregation by the
        // bandwidth just updated
        let mut is_round_start = false;
        if bytes_acked > 0 {
            is_round_start =
                self.max_acked_packet_number > self.current_round_trip_end_packet_number;
            if is_round_start {
                self.current_round_trip_end_packet_number = self.max_sent_packet_number;
                self.round_count = self.round_count.saturating_add(1);
                self.delivered_last_round = core::mem::take(&mut self.delivered_in_round);
            }
            self.delivered_in_round = self.delivered_in_round.saturating_add(bytes_acked);
        }
        let min_rtt_expired = self
            .sample
            .take()
            .is_some_and(|sample| self.update_bandwidth_and_min_rtt(now, &sample));

        self.update_recovery_state(is_round_start);

        let excess_acked = self.ack_aggregation.update_ack_aggregation_bytes(
            bytes_acked,
            now,
            self.round_count,
            self.max_bandwidth.get(),
        );

        if is_round_start {
            self.rounds_since_bw_probe = self.rounds_since_bw_probe.saturating_add(1);
        }
        if let Mode::ProbeBw(phase) = self.mode {
            self.update_probe_bw_phase(phase, now, in_flight, is_round_start);
        }

        // A sample of a phase the application limited says nothing of whether the pipe is full
        if is_round_start && !self.is_at_full_bandwidth {
            self.check_if_full_bw_reached(self.last_sample_app_limited);
        }

        self.maybe_exit_startup_or_drain(now, in_flight);

        self.maybe_enter_or_exit_probe_rtt(now, is_round_start, in_flight, min_rtt_expired);

        // After the model is updated, recalculate the pacing rate and congestion window.
        self.calculate_pacing_rate();
        self.calculate_cwnd(bytes_acked, excess_acked);
        self.calculate_recovery_window(bytes_acked, self.loss_state.lost_bytes, in_flight);

        self.loss_state.reset();
    }

    fn on_congestion_event(
        &mut self,
        _now: Instant,
        _sent: Instant,
        _is_persistent_congestion: bool,
        lost_bytes: u64,
    ) {
        self.loss_state.lost_bytes = self.loss_state.lost_bytes.saturating_add(lost_bytes);
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        self.current_mtu = new_mtu as u64;
        self.min_cwnd = calculate_min_window(self.current_mtu);
        self.init_cwnd = self.initial_window().max(self.min_cwnd);
        self.cwnd = self.cwnd.max(self.min_cwnd);
    }

    fn window(&self) -> u64 {
        if self.mode == Mode::ProbeRtt {
            return self.get_probe_rtt_cwnd();
        } else if self.recovery_state.in_recovery() && self.mode != Mode::Startup {
            return self.cwnd.min(self.recovery_window);
        }
        self.cwnd
    }

    /// The rate its model sends at, as Chromium's BBR paces (`BbrSender::PacingRate`): the gain of
    /// its phase times its bandwidth, or, before it has one, the startup gain times the initial
    /// window a least round trip; none before a round trip is measured (the connection's own rule).
    /// The port computed the rate and never gave it to the pacer, which sent five quarters of the
    /// window a round trip: Drain's gain (0.35) and ProbeBW's cycle moved nothing, and a sender the
    /// window held kept its window in flight, about a bandwidth-delay product queued at its
    /// bottleneck (`VENDORED.md` §31).
    fn pacing_rate(&self) -> Option<u64> {
        if self.pacing_rate != 0 {
            return Some(self.pacing_rate);
        }
        if self.min_rtt.is_zero() {
            return None;
        }
        bw_from_delta(self.init_cwnd, self.min_rtt)
            .map(|rate| float::saturating_u64(rate as f64 * f64::from(self.high_gain)))
    }

    fn metrics(&self) -> ControllerMetrics {
        ControllerMetrics {
            congestion_window: self.window(),
            ssthresh: None,
            // Bits per second: the rate it paces at, the start-up's before its model has one.
            pacing_rate: self.pacing_rate().map(|rate| rate.saturating_mul(8)),
        }
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(self.clone())
    }

    fn initial_window(&self) -> u64 {
        self.config
            .initial_window
            .unwrap_or_else(|| initial_window(self.current_mtu))
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

/// Configuration for the [`Bbr`] congestion controller
#[derive(Debug, Clone, Default)]
pub struct BbrConfig {
    /// `None`: RFC 9002 §7.2's, by the path's datagram size
    initial_window: Option<u64>,
}

impl BbrConfig {
    /// Limit on the amount of outstanding data in bytes before any is acknowledged
    ///
    /// By default RFC 9002 §7.2's, `min(10 * max_datagram_size, max(2 * max_datagram_size, 14720))`,
    /// recalculated as the path's datagram size changes, as CUBIC's and NewReno's are; a value set
    /// here is fixed. Upstream's default was 200 datagrams of 1,200 bytes, 240,000 bytes: Chromium's
    /// bound on a window resumed from a cached bandwidth (`kMaxInitialCongestionWindow`), not a
    /// start, and the bound the path's warm-up spends to scales with it (`VENDORED.md` §21).
    pub fn initial_window(&mut self, value: u64) -> &mut Self {
        self.initial_window = Some(value);
        self
    }
}

#[derive(Debug, Default, Copy, Clone)]
struct AckAggregationState {
    max_ack_height: MinMax,
    aggregation_epoch_start_time: Option<Instant>,
    aggregation_epoch_bytes: u64,
}

impl AckAggregationState {
    fn update_ack_aggregation_bytes(
        &mut self,
        newly_acked_bytes: u64,
        now: Instant,
        round: u64,
        max_bandwidth: u64,
    ) -> u64 {
        // Compute how many bytes are expected to be delivered, assuming max
        // bandwidth is correct.
        // Byte counts: saturating holds them at a size no connection reaches
        let elapsed_micros = u64::try_from(
            now.saturating_duration_since(self.aggregation_epoch_start_time.unwrap_or(now))
                .as_micros(),
        )
        .unwrap_or(u64::MAX);
        let expected_bytes_acked = max_bandwidth.saturating_mul(elapsed_micros) / 1_000_000;

        // Reset the current aggregation epoch as soon as the ack arrival rate is
        // less than or equal to the max bandwidth.
        if self.aggregation_epoch_bytes <= expected_bytes_acked {
            // Reset to start measuring a new aggregation epoch.
            self.aggregation_epoch_bytes = newly_acked_bytes;
            self.aggregation_epoch_start_time = Some(now);
            return 0;
        }

        // Compute how many extra bytes were delivered vs max bandwidth.
        // Include the bytes most recently acknowledged to account for stretch acks.
        self.aggregation_epoch_bytes = self
            .aggregation_epoch_bytes
            .saturating_add(newly_acked_bytes);
        // Above the expected bytes, as checked just before
        let diff = self
            .aggregation_epoch_bytes
            .saturating_sub(expected_bytes_acked);
        self.max_ack_height.update_max(round, diff);
        diff
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum Mode {
    // Startup phase of the connection.
    Startup,
    // After achieving the highest possible bandwidth during the startup, lower
    // the pacing rate in order to drain the queue.
    Drain,
    // Cruising mode.
    ProbeBw(ProbeBw),
    // Temporarily slow down sending in order to empty the buffer and measure
    // the real minimum RTT.
    ProbeRtt,
}

/// BBRv3's ProbeBW phases (draft-ietf-ccwg-bbr, "ProbeBW"): drain what the last probe queued,
/// cruise at the estimated bandwidth until a probe is due, refill the pipe for a round trip, then
/// climb past the estimate to probe for more.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum ProbeBw {
    Down,
    Cruise,
    Refill,
    /// The climb, `from` the bytes in flight as it began, in `round`
    Up {
        from: u64,
        round: u64,
    },
}

impl ProbeBw {
    /// The phase's pacing and window gains (draft-ietf-ccwg-bbr: `BBR.pacing_gain` 0.90 in
    /// ProbeBW_DOWN, 1.0 in ProbeBW_CRUISE and ProbeBW_REFILL, 1.25 in ProbeBW_UP; `BBR.cwnd_gain`
    /// `BBR.DefaultCwndGain` 2, and 2.25 in ProbeBW_UP)
    fn gains(self) -> (f32, f32) {
        match self {
            Self::Down => (0.90, 2.0),
            Self::Cruise | Self::Refill => (1.0, 2.0),
            Self::Up { .. } => (1.25, 2.25),
        }
    }
}

// Indicates how the congestion control limits the amount of bytes in flight.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum RecoveryState {
    // Do not limit.
    NotInRecovery,
    // Allow an extra outstanding byte for each byte acknowledged.
    Conservation,
    // Allow two extra outstanding bytes for each byte acknowledged (slow
    // start).
    Growth,
}

impl RecoveryState {
    pub(super) fn in_recovery(&self) -> bool {
        !matches!(self, Self::NotInRecovery)
    }
}

#[derive(Debug, Clone, Default)]
struct LossState {
    lost_bytes: u64,
}

impl LossState {
    pub(super) fn reset(&mut self) {
        self.lost_bytes = 0;
    }

    pub(super) fn has_losses(&self) -> bool {
        self.lost_bytes != 0
    }
}

/// Bytes a second from `bytes` over `delta`, computed in u128 (upstream's u64 product overflowed
/// past 18 GB) and saturating into a u64; none over an empty interval
fn bw_from_delta(bytes: u64, delta: Duration) -> Option<u64> {
    /// Nanoseconds in a second
    const NANOS_PER_SEC: u128 = 1_000_000_000;
    let bytes_per_second = u128::from(bytes)
        .saturating_mul(NANOS_PER_SEC)
        .checked_div(delta.as_nanos())?;
    Some(u64::try_from(bytes_per_second).unwrap_or(u64::MAX))
}

fn calculate_min_window(current_mtu: u64) -> u64 {
    4u64.saturating_mul(current_mtu)
}

// The gain used for the STARTUP, equal to 2/ln(2).
/// The gain used for STARTUP, 2/ln(2) (draft-cardwell-iccrg-bbr-congestion-control §4.6.1)
const K_DEFAULT_HIGH_GAIN: f32 = 2.885;
/// The least ProbeBW waits from its descent before it probes again: 2 s, to which
/// `BBRPickProbeWait` adds a draw of up to 1 s (draft-ietf-ccwg-bbr)
const BW_PROBE_WAIT_LEAST: Duration = Duration::from_secs(2);
/// The most round trips ProbeBW waits to probe however large its window, 63
/// (draft-ietf-ccwg-bbr, `BBRIsRenoCoexistenceProbeTime`; Linux `tcp_bbr.c` BBRv3,
/// `bw_probe_max_rounds`)
const BW_PROBE_MAX_ROUNDS: u64 = 63;
/// The share BBRv3 leaves free for cross traffic in the bottleneck's buffer, 0.15 of its
/// loss-learned bound on what it has in flight (draft-ietf-ccwg-bbr, `BBR.Headroom`); here, the
/// share of the bandwidth-delay product ProbeBW's climb adds in flight at most
const HEADROOM: f32 = 0.15;
/// The most round trips ProbeBW's climb lasts, 2, from its gain and the headroom: paced at 1.25,
/// it adds a quarter of the product a round trip to what a full path holds, so the headroom
/// (0.15) within its first round trip, ⌈0.15 / 0.25⌉; and that round trip's packets, the probe's
/// delivery-rate samples, are acknowledged within the next. A climb that has added less by then
/// was held under its rate by something other than the path: its window, or its peer's flow
/// control, which a longer climb would not move
const PROBE_UP_ROUNDS: u64 = 2;

/// The bandwidth growth per round that keeps STARTUP going, 25% (BBR draft §4.3.2.2)
const K_STARTUP_GROWTH_TARGET: f32 = 1.25;
/// Rounds without that growth before STARTUP ends, 3 (BBR draft §4.3.2.2)
const K_ROUND_TRIPS_WITHOUT_GROWTH_BEFORE_EXITING_STARTUP: u8 = 3;

/// ProbeRTT sizes its window from the BDP (upstream's choice)
const PROBE_RTT_BASED_ON_BDP: bool = true;

#[cfg(test)]
mod tests {
    use super::super::BASE_DATAGRAM_SIZE;
    use super::*;
    use crate::connection::{Delivery, RttEstimator, Snapshot};
    use std::collections::VecDeque;
    use std::time::Duration;

    const PACKET: u64 = 1_200;

    /// An acknowledgement due: when, the packet's send, its snapshot, whether it went app-limited,
    /// and its number
    type Due = (Instant, Instant, Snapshot, bool, u64);

    /// A connection's side of the controller: the path's delivery and round trip, sampled as a
    /// connection samples them, an acknowledgement a packet
    struct Sender {
        bbr: Bbr,
        delivery: Delivery,
        rtt: RttEstimator,
        in_flight: u64,
        sent: u64,
        /// Each packet's bytes, the path's datagram
        packet: u64,
    }

    impl Sender {
        fn new() -> Self {
            Self::sized(BASE_DATAGRAM_SIZE as u16)
        }

        /// A sender whose packets are each a datagram of `mtu` bytes
        fn sized(mtu: u16) -> Self {
            Self {
                bbr: Bbr::seeded(BbrConfig::default(), mtu, 0),
                delivery: Delivery::default(),
                rtt: RttEstimator::new(Duration::from_millis(333)),
                in_flight: 0,
                sent: 0,
                packet: u64::from(mtu),
            }
        }

        /// A packet goes at `now`: its snapshot, whether it went app-limited, and its number
        fn send(&mut self, now: Instant) -> (Snapshot, bool, u64) {
            let (snapshot, app_limited) = self.delivery.on_sent(now, self.in_flight);
            let number = self.sent;
            self.bbr.on_sent(now, self.packet, number);
            self.in_flight += self.packet;
            self.sent += 1;
            (snapshot, app_limited, number)
        }

        /// The packet `number`, sent at `sent` with `snapshot`, is acknowledged at `now`: its
        /// round trip
        fn ack(&mut self, (now, sent, snapshot, app_limited, number): Due) -> Duration {
            self.in_flight -= self.packet;
            self.bbr.on_ack(now, sent, self.packet, false, &self.rtt);
            let round_trip = now - sent;
            self.rtt.update(Duration::ZERO, round_trip);
            self.delivery
                .on_acked(now, sent, self.packet, snapshot, app_limited);
            if let Some(sample) = self.delivery.sample(now, self.rtt.min()) {
                self.bbr.on_delivered(now, &sample);
            }
            self.bbr
                .on_end_acks(now, self.in_flight, false, Some(number));
            round_trip
        }
    }

    fn start() -> Instant {
        hyper_sim::Anchor::new().instant(0).unwrap()
    }

    /// A sender its peer's flow control holds is app-limited, and stays in startup: it never sees
    /// full bandwidth. Paced at four packets a millisecond over a round trip of one, its window
    /// grows towards the target, the gain times the bandwidth-delay product it measures, and no
    /// further, however many bytes are acknowledged. The port grew it by every byte acknowledged:
    /// it compared the gain, not the window, with the target (Chromium's
    /// `CalculateCongestionWindow`), and its estimate, fed no app-limited sample, stayed zero, so
    /// every byte acknowledged was ack aggregation's excess (RFC 9002 §7.8).
    #[test]
    fn an_app_limited_sender_in_startup_grows_its_window_to_the_target_and_no_further() {
        let (gap, round_trip) = (Duration::from_micros(250), Duration::from_millis(1));
        let mut sender = Sender::new();
        let start = start();
        let mut due: VecDeque<Due> = VecDeque::new();
        let mut halfway = 0;
        for number in 0..8_000_u32 {
            let now = start + gap * number;
            while due.front().is_some_and(|(at, ..)| *at <= now) {
                sender.ack(due.pop_front().unwrap());
            }
            let (snapshot, app_limited, number) = sender.send(now);
            due.push_back((now + round_trip, now, snapshot, app_limited, number));
            // Nothing more to send, the window open
            assert!(sender.in_flight < sender.bbr.window());
            sender.delivery.on_app_limited(sender.in_flight);
            if number == 3_999 {
                halfway = sender.bbr.window();
            }
        }
        // 8,000 packets, 9.6 MB; the path carried four a millisecond: 4.8 KB a round trip. The
        // window is the target, the startup gain (2.89) times that and ack aggregation's excess,
        // and the second half of the bytes acknowledged grew it not at all.
        let bdp = 4 * PACKET;
        let window = sender.bbr.window();
        assert!(
            window <= 6 * bdp,
            "the window grew past the target: {window} B for a BDP of {bdp} B"
        );
        assert_eq!(
            window, halfway,
            "4.8 MB more acknowledged, the window unmoved"
        );
        assert_eq!(sender.bbr.mode, Mode::Startup);
    }

    /// A bottleneck of 12.5 MB/s (100 Mbit/s)
    const RATE: u64 = 12_500_000;
    /// A packet's time at the bottleneck: 96 µs
    const SERIALIZE: Duration = Duration::from_nanos(PACKET * 1_000_000_000 / RATE);

    /// A packet's round trip alone over `propagation` each way, and the path's bandwidth-delay
    /// product
    fn alone(propagation: Duration) -> (Duration, u64) {
        let alone = 2 * propagation + SERIALIZE;
        let bdp = RATE * u64::try_from(alone.as_nanos()).unwrap() / 1_000_000_000;
        (alone, bdp)
    }

    /// What a bulk sender saw through the bottleneck and `propagation` each way, its sends held
    /// by the window alone or also paced at the rate the controller states: the controller, and
    /// the longest round trip of the second half of its packets
    fn bulk(propagation: Duration, paced: bool) -> (Bbr, Duration) {
        const PACKETS: u64 = 8_000;
        let mut sender = Sender::new();
        let mut now = start();
        let (mut free, mut next_send) = (now, now);
        let mut due: VecDeque<Due> = VecDeque::new();
        let (mut acked, mut most) = (0, Duration::ZERO);
        while acked < PACKETS {
            let open = sender.in_flight + PACKET <= sender.bbr.window() && sender.sent < PACKETS;
            if open && now >= next_send {
                let (snapshot, app_limited, number) = sender.send(now);
                free = free.max(now) + SERIALIZE;
                due.push_back((free + 2 * propagation, now, snapshot, app_limited, number));
                if let Some(rate) = sender.bbr.pacing_rate().filter(|_| paced) {
                    next_send = now + Duration::from_nanos(PACKET * 1_000_000_000 / rate);
                }
                continue;
            }
            // The next event: the pacer's release, if the window is open and it comes first, or
            // the next acknowledgement
            if open && due.front().is_none_or(|(at, ..)| next_send < *at) {
                now = next_send;
                continue;
            }
            let next = due.pop_front().unwrap();
            now = now.max(next.0);
            let round_trip = sender.ack(next);
            acked += 1;
            if acked > PACKETS / 2 {
                most = most.max(round_trip);
            }
        }
        (sender.bbr, most)
    }

    /// A sender with all it can send, its window alone holding it, through the bottleneck and 40 µs
    /// each way, a product of 2.2 kB: its bandwidth is the bottleneck's, and its window a few times
    /// the product, so the queue it keeps is a few packets. With the port's estimator, the bytes of
    /// each packet acknowledged over the gap since the acknowledgement before and of the latest
    /// packet sent over the gap since the one before, whichever packets those were, a pair on this
    /// path estimated 357 MB/s and its window grew to 147 kB, 65 times the product, its queue
    /// lengthening the round trip from 143 µs to 5 ms (`VENDORED.md` §30).
    #[test]
    fn a_bulk_sender_measures_its_bottleneck_and_keeps_a_window_of_a_few_bandwidth_delay_products()
    {
        let propagation = Duration::from_micros(40);
        let (bbr, most) = bulk(propagation, false);
        let (alone, bdp) = alone(propagation);
        let estimate = bbr.max_bandwidth.get();
        assert!(
            (RATE * 9 / 10..=RATE).contains(&estimate),
            "estimated {estimate} B/s of a {RATE} B/s bottleneck"
        );
        assert_eq!(bbr.min_rtt, alone);
        let window = bbr.window();
        assert!(
            window <= 4 * bdp,
            "a window of {window} B for a product of {bdp} B"
        );
        assert!(
            most <= alone * 4,
            "round trips to {most:?} on a path of {alone:?}"
        );
    }

    /// A sender held by its window alone over 1 ms each way, a product of 26 kB, keeps its window in
    /// flight, about two products, and the queue that leaves lengthens its round trips to about
    /// three times the path's (2.98 measured; 2.88 at 10 ms each way). Paced at the rate BBR
    /// states, what it has in flight is about the product, and its longest round trip is ProbeBW's
    /// probe past the path's, a quarter or so (1.30; 1.25 at 10 ms). The port never gave the pacer
    /// its rate (`VENDORED.md` §31).
    #[test]
    fn a_paced_bulk_sender_keeps_about_its_bandwidth_delay_product_in_flight() {
        let propagation = Duration::from_millis(1);
        let (alone, _) = alone(propagation);
        let (held, held_most) = bulk(propagation, false);
        assert!(matches!(held.mode, Mode::ProbeBw(_)));
        assert!(
            held_most > alone * 2,
            "round trips to {held_most:?} on a path of {alone:?}"
        );
        let (paced, most) = bulk(propagation, true);
        println!(
            "longest round trip at 1 ms each way: window-held {:.2}, paced {:.2} of the path's",
            held_most.as_secs_f64() / alone.as_secs_f64(),
            most.as_secs_f64() / alone.as_secs_f64()
        );
        assert!(matches!(paced.mode, Mode::ProbeBw(_)));
        let estimate = paced.max_bandwidth.get();
        assert!(
            (RATE * 9 / 10..=RATE).contains(&estimate),
            "estimated {estimate} B/s of a {RATE} B/s bottleneck"
        );
        assert!(
            most <= alone * 3 / 2,
            "round trips to {most:?} on a path of {alone:?}"
        );
    }

    /// RFC 9002 §7.2's initial window by the path's datagram size, as CUBIC's and NewReno's are; a
    /// window set in the configuration is kept whatever the datagram size
    /// What the controller tells the connection's statistics it paces at is what it paces at:
    /// nothing before it has a round trip, its start-up's rate (its gain times its first window a
    /// round trip) until its model has a bandwidth, the model's after. It told a rate of zero
    /// until its model had one, where it paced at the start-up's.
    #[test]
    fn the_rate_reported_is_the_rate_paced_at() {
        let mut sender = Sender::new();
        assert_eq!(
            (sender.bbr.pacing_rate(), sender.bbr.metrics().pacing_rate),
            (None, None)
        );
        let began = start();
        let (snapshot, app_limited, number) = sender.send(began);
        let acked = began + Duration::from_millis(10);
        sender.ack((acked, began, snapshot, app_limited, number));
        let paced = sender.bbr.pacing_rate();
        assert!(paced.is_some_and(|rate| rate > 0));
        assert_eq!(sender.bbr.metrics().pacing_rate, paced.map(|rate| rate * 8));
    }

    /// A sender the application limits, a burst of 20 packets every round trip, loses one when
    /// what it has in flight is the last burst's tail: recovery holds it to what the path
    /// delivered in its latest round trip, the 19 of that burst acknowledged, where conserved at
    /// what was in flight, its window was the least BBR keeps, four packets, and each burst waited
    /// for acknowledgements.
    #[test]
    fn a_loss_holds_an_app_limited_sender_to_no_less_than_its_latest_round_delivered() {
        const BURST: u64 = 20;
        let round_trip = Duration::from_millis(10);
        let mut sender = Sender::new();
        // Out of startup, its window well past what it sends
        sender.bbr.mode = Mode::ProbeBw(ProbeBw::Cruise);
        sender.bbr.is_at_full_bandwidth = true;
        sender.bbr.cwnd = 1_000 * PACKET;
        let start = start();
        let mut due: VecDeque<Due> = VecDeque::new();
        for burst in 0..10u32 {
            let now = start + round_trip * burst;
            while due.front().is_some_and(|(at, ..)| *at <= now) {
                sender.ack(due.pop_front().unwrap());
            }
            for _ in 0..BURST {
                let (snapshot, app_limited, number) = sender.send(now);
                due.push_back((now + round_trip, now, snapshot, app_limited, number));
            }
            sender.delivery.on_app_limited(sender.in_flight);
        }
        // The last burst acknowledged but its last packet, and that one lost
        let at = start + round_trip * 10;
        while due.len() > 1 {
            sender.ack(due.pop_front().unwrap());
        }
        let (_, sent, ..) = due.pop_front().unwrap();
        sender.in_flight -= PACKET;
        assert_eq!(sender.in_flight, 0);
        sender.bbr.on_congestion_event(at, sent, false, PACKET);
        // A packet sent and acknowledged after the loss: the acknowledgement that begins recovery
        let (snapshot, app_limited, number) = sender.send(at);
        sender.ack((at + round_trip, at, snapshot, app_limited, number));
        assert!(sender.bbr.recovery_state.in_recovery());
        assert_eq!(sender.bbr.min_cwnd, 4 * PACKET);
        assert_eq!(sender.bbr.window(), (BURST - 1) * PACKET);
    }

    #[test]
    fn the_initial_window_is_rfc_9002s_by_the_datagram_size_unless_set() {
        let mut bbr = Bbr::new(BbrConfig::default(), BASE_DATAGRAM_SIZE as u16);
        assert_eq!((bbr.window(), bbr.initial_window()), (12_000, 12_000));
        bbr.on_mtu_update(1_452);
        assert_eq!(bbr.initial_window(), 14_520);
        let mut config = BbrConfig::default();
        config.initial_window(30_000);
        let mut set = Bbr::new(config, BASE_DATAGRAM_SIZE as u16);
        assert_eq!((set.window(), set.initial_window()), (30_000, 30_000));
        set.on_mtu_update(1_452);
        assert_eq!(set.initial_window(), 30_000);
    }

    /// A bottleneck: its rate in bytes a second, its propagation each way, and its datagram
    #[derive(Clone, Copy)]
    struct Link {
        rate: u64,
        propagation: Duration,
        mtu: u16,
    }

    impl Link {
        /// Its bandwidth-delay product, in bytes: the rate over a datagram's round trip alone
        fn bdp(&self) -> u64 {
            let alone = 2 * self.propagation.as_nanos() as u64
                + u64::from(self.mtu) * 1_000_000_000 / self.rate;
            self.rate * alone / 1_000_000_000
        }
    }

    /// ProbeBW's climbs over a run: how many began, and the most round trips one lasted
    #[derive(Debug, Default)]
    struct Climbs {
        began: u64,
        longest: u64,
        since: Option<u64>,
    }

    impl Climbs {
        /// The controller after an acknowledgement
        fn saw(&mut self, bbr: &Bbr) {
            let climbing = matches!(bbr.mode, Mode::ProbeBw(ProbeBw::Up { .. }));
            match (climbing, self.since) {
                (true, None) => {
                    self.began += 1;
                    self.since = Some(bbr.round_count);
                }
                (false, Some(since)) => {
                    self.longest = self.longest.max(bbr.round_count - since);
                    self.since = None;
                }
                _ => {}
            }
        }

        /// The longest climb, one still under way counted to `bbr`'s round
        fn longest(&self, bbr: &Bbr) -> u64 {
            self.since.map_or(self.longest, |since| {
                self.longest.max(bbr.round_count - since)
            })
        }
    }

    /// A bulk sender of `packets` through `link`, held by its window and, if `paced`, paced at
    /// the rate the controller states. Returns the sender, its climbs over the run, and when the
    /// last acknowledgement came.
    fn through(link: Link, packets: u64, paced: bool) -> (Sender, Climbs, Instant) {
        let mut sender = Sender::sized(link.mtu);
        let packet = sender.packet;
        let serialize = Duration::from_nanos(packet * 1_000_000_000 / link.rate);
        let mut now = start();
        let (mut free, mut next_send) = (now, now);
        let mut due: VecDeque<Due> = VecDeque::new();
        let mut climbs = Climbs::default();
        while sender.sent < packets || !due.is_empty() {
            let open = sender.in_flight + packet <= sender.bbr.window() && sender.sent < packets;
            if open && now >= next_send {
                let (snapshot, app_limited, number) = sender.send(now);
                free = free.max(now) + serialize;
                due.push_back((
                    free + 2 * link.propagation,
                    now,
                    snapshot,
                    app_limited,
                    number,
                ));
                if let Some(rate) = sender.bbr.pacing_rate().filter(|_| paced) {
                    next_send = now + Duration::from_nanos(packet * 1_000_000_000 / rate);
                }
                continue;
            }
            if open && due.front().is_none_or(|(at, ..)| next_send < *at) {
                now = next_send;
                continue;
            }
            let next = due.pop_front().unwrap();
            now = now.max(next.0);
            sender.ack(next);
            climbs.saw(&sender.bbr);
        }
        (sender, climbs, now)
    }

    /// The most round trips a climb may last, `PROBE_UP_ROUNDS` as its comment derives it
    const CLIMB_ROUNDS: u64 = 2;

    /// A window-held sender on a 40 µs path, a product of 2.2 kB under BBR's floor of four
    /// datagrams, climbs and descends: its climb ends within two round trips. The headroom was
    /// the window's floor, 4.8 kB, more than the climb's window of 2.25 products let it add, so
    /// the climb never ended
    #[test]
    fn a_climb_on_a_path_of_a_few_datagrams_ends() {
        let link = Link {
            rate: RATE,
            propagation: Duration::from_micros(40),
            mtu: PACKET as u16,
        };
        assert!(link.bdp() < 4 * PACKET);
        let (sender, climbs, _) = through(link, 8_000, false);
        assert!(climbs.began > 1, "{climbs:?}");
        assert!(
            climbs.longest(&sender.bbr) <= CLIMB_ROUNDS,
            "a climb lasted {} round trips: {climbs:?}",
            climbs.longest(&sender.bbr)
        );
    }

    /// A paced sender of 8,954-byte jumbo datagrams on a 1 Gbit/s link 100 µs each way, a product
    /// of about four of them, climbs and descends: its climb ends within two round trips, where
    /// the window's floor of four jumbo datagrams, 35.8 kB, held it climbing
    #[test]
    fn a_climb_with_jumbo_datagrams_ends() {
        let link = Link {
            rate: 125_000_000,
            propagation: Duration::from_micros(100),
            mtu: 8_954,
        };
        assert!(link.bdp() < 5 * 8_954);
        let (sender, climbs, _) = through(link, 20_000, true);
        assert!(climbs.began > 1, "{climbs:?}");
        assert!(
            climbs.longest(&sender.bbr) <= CLIMB_ROUNDS,
            "a climb lasted {} round trips: {climbs:?}",
            climbs.longest(&sender.bbr)
        );
    }

    /// A climb that loses a packet before it adds the headroom, as through a buffer shallower than
    /// the headroom, which drops what the climb adds first, ends at the acknowledgement that tells
    /// the loss. Nothing ended it: it climbed at 1.25 through every loss
    #[test]
    fn a_loss_ends_a_climb() {
        let link = Link {
            rate: RATE,
            propagation: Duration::from_millis(1),
            mtu: PACKET as u16,
        };
        let (mut sender, _, mut now) = through(link, 4_000, true);
        let round_trip = 2 * link.propagation;
        let mut due: VecDeque<Due> = VecDeque::new();
        for _ in 0..link.bdp() / sender.packet {
            let (snapshot, app_limited, number) = sender.send(now);
            due.push_back((now + round_trip, now, snapshot, app_limited, number));
        }
        sender.bbr.mode = Mode::ProbeBw(ProbeBw::Up {
            from: sender.in_flight,
            round: sender.bbr.round_count,
        });
        let (at, sent, ..) = due.pop_front().unwrap();
        sender.in_flight -= sender.packet;
        sender
            .bbr
            .on_congestion_event(at, sent, false, sender.packet);
        // The next acknowledgement tells the loss, a packet sent for the one it acknowledges
        let next = due.pop_front().unwrap();
        now = next.0;
        sender.send(now);
        sender.ack(next);
        assert_eq!(sender.bbr.mode, Mode::ProbeBw(ProbeBw::Down));
    }

    /// A sender out of a bulk run that then sends an eighth of the product a round trip, its
    /// application limiting it, still probes when a probe is due: each climb ends within two round
    /// trips, at its first sample of the application. Such a sender never adds the headroom, and
    /// its samples never expire its least round trip, so nothing ended the climb
    #[test]
    fn an_app_limited_climb_ends() {
        let link = Link {
            rate: RATE,
            propagation: Duration::from_millis(1),
            mtu: PACKET as u16,
        };
        let (mut sender, _, mut now) = through(link, 4_000, true);
        assert!(matches!(sender.bbr.mode, Mode::ProbeBw(_)));
        let round_trip = 2 * link.propagation;
        let burst = (link.bdp() / 8 / sender.packet).max(1);
        let mut climbs = Climbs::default();
        let mut due: VecDeque<Due> = VecDeque::new();
        for _ in 0..2 * BW_PROBE_MAX_ROUNDS + 10 {
            for _ in 0..burst {
                let (snapshot, app_limited, number) = sender.send(now);
                due.push_back((now + round_trip, now, snapshot, app_limited, number));
            }
            sender.delivery.on_app_limited(sender.in_flight);
            now += round_trip;
            while due.front().is_some_and(|(at, ..)| *at <= now) {
                sender.ack(due.pop_front().unwrap());
                climbs.saw(&sender.bbr);
            }
        }
        assert!(climbs.began > 0, "no probe came due: {climbs:?}");
        assert!(
            climbs.longest(&sender.bbr) <= CLIMB_ROUNDS,
            "a climb lasted {} round trips: {climbs:?}",
            climbs.longest(&sender.bbr)
        );
    }
}
