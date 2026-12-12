##############################################################################
#
#  Data::Tools::Process::Sigs signal flags and %SIG save/restore
#  Copyright (c) 2026 Vladi Belperchinov-Shabanski "Cade"
#                     <cade@noxrun.com>
#               http://cade.noxrun.com/
#
#  GPLv2
#
##############################################################################
#
#  NOTE: signal handlers installed by sig_flags_install() only increment a
#  per-signal counter. the program main loop(s) check the counters with
#  sig_pending() or sig_peek() and do the actual work. this way handlers
#  never call object methods, hold no object references and never run
#  high-level code at random places. the cost is a lag between the signal
#  and its handling, up to the next main loop check.
#
#  NOTE: signals and their handlers are process-wide, so the counters and
#  the save stack are process globals too, shared by all code in the
#  process. a signal is counted once, whoever checks it first with
#  sig_pending() takes it, sig_peek() does not take it.
#
#  NOTE: only perl "safe" (deferred) signals are supported, which is the
#  default. with PERL_SIGNALS=unsafe the handler may run in the middle of a
#  hash update and corrupt the counters or worse.
#
#  NOTE: perl handlers (code references, including the flag handler) do NOT
#  protect END blocks. when the program exits, signals with perl handlers are
#  back to the system default before END blocks run, so INT, TERM, HUP, etc.
#  kill the process while END blocks run. only IGNORE stays. call
#  sig_ignore() right before exit() to protect END blocks. do not set
#  signals with local() in an outer frame: exit() unwinds it and restores
#  the old value before END blocks run.
#
#  NOTE: forked processes inherit the counters and the save stack. a forked
#  process should call sig_reinit() right after fork, unless it wants the
#  parent's pending signals.
#
##############################################################################
package Data::Tools::Process::Sigs;
use strict;
use Exporter;
use Config;

our $VERSION = '1.65'; #cc20261212 release 1.65, Sigs added

our @ISA    = qw( Exporter );
our @EXPORT = qw(
                  sig_flags_install
                  sig_pending
                  sig_peek
                  sig_reset
                  sig_reinit

                  sig_ignore
                  sig_default

                  sig_push
                  sig_pop
                );

# named signal sets, can be used anywhere a signal name is expected.
# names must start with SIGSET_, new sets may be added by the caller.
# keys: upper case A-Z 0-9 _, values: upper case signal names only,
# no nested sets (a set name inside a set dies as unknown signal)
our %SIGSET = (
              'SIGSET_INT'    => [ qw( INT TERM                    ) ],
              'SIGSET_TERM'   => [ qw( INT TERM                    ) ],
              'SIGSET_USR'    => [ qw(              USR1 USR2      ) ],
              'SIGSET_CTRL'   => [ qw( INT TERM HUP USR1 USR2      ) ],
              'SIGSET_DAEMON' => [ qw( INT TERM HUP USR1 USR2 CHLD ) ],
              'SIGSET_RT'     => [ qw(                             ) ], # filled at load, empty without real-time signals
              'SIGSET_DX'     => [ qw( INT TERM HUP USR1 USR2 CHLD ) ], # DAEMON EXTENDED, real-time added at load
              );

my %PENDING; # signal name => count of received signals, not checked yet
my @STACK;   # saved %SIG frames: { 'PID' => $$, 'SIG' => [ [ name, value ], ... ] }

# signal name or number => canonical name (first name of the signal number
# in $Config{ 'sig_name' }, so aliases like CLD and CHLD are the same)
my %SIGMAP;
# real-time signals range, for RT<n> names (RTMIN+n) and SIGSET_RT
my $RTMIN;
my $RTMAX;

{
  my @names = split ' ', $Config{ 'sig_name' };
  my @nums  = split ' ', $Config{ 'sig_num'  };
  my %num_name;
  my %name_num;
  for my $i ( 0 .. $#names )
    {
    my $num = $nums[ $i ];
    $num_name{ $num } //= $names[ $i ];
    $name_num{ $names[ $i ] } = $num;
    $SIGMAP{ $names[ $i ] } = $num_name{ $num };
    $SIGMAP{ $num }       //= $num_name{ $num }; # numeric signal names
    }
  delete @SIGMAP{ grep { $SIGMAP{ $_ } =~ /^(ZERO|KILL|STOP)$/ } keys %SIGMAP }; # cannot be caught or ignored

  #cc20261212 run-time range from the C library (glibc reserves the first
  #cc20261212 real-time signals for itself), perl build-time values if missing
  $RTMIN = eval { require POSIX; POSIX::SIGRTMIN() } // $name_num{ 'RTMIN' };
  $RTMAX = eval { require POSIX; POSIX::SIGRTMAX() } // $name_num{ 'RTMAX' };

  if( $RTMIN > 0 )
    {
    # RTMIN and RTMAX first, only when real-time signals exist
    push @{ $SIGSET{ $_ } }, qw( RTMIN RTMAX ) for qw( SIGSET_RT SIGSET_DX );
    my $z;
    while( ++$z < $RTMAX - $RTMIN )
      {
      push @{ $SIGSET{ 'SIGSET_RT' } }, "RT$z";
      push @{ $SIGSET{ 'SIGSET_DX' } }, "RT$z";
      }
    }

  # perl NUM<n> names outside RTMIN..RTMAX are reserved by the C
  # library (glibc 32, 33), handlers on them are silently not set
  delete @SIGMAP{ grep { $SIGMAP{ $_ } =~ /^NUM\d+$/ and ( $RTMIN < 1 or $name_num{ $SIGMAP{ $_ } } < $RTMIN or $name_num{ $SIGMAP{ $_ } } > $RTMAX ) } keys %SIGMAP };
}

##############################################################################

# the only handler installed by sig_flags_install(), perl passes the name
sub __sig_flag_handler
{
  $PENDING{ $SIGMAP{ $_[0] } // $_[0] }++;
}

# expands sets and normalizes signal names to canonical ones, keeps the
# order, removes duplicates. dies on unknown names and sets.
sub __sig_names
{
  my @sigs = map { /^\s*(SIGSET_[A-Z_0-9]+)\s*$/i ? @{ $SIGSET{ uc $1 } || die "Data::Tools::Process::Sigs: unknown signal set [$_]\n" } : $_ } @_;
  my @res;
  my %seen;
  for my $n ( @sigs )
    {
    my $s = uc $n;
    $s =~ s/^\s+|\s+$//g;
    $s =~ s/^SIG(?=.)//;
    my $c;
    # RTMIN and RTMAX use the run-time range too, as RT<n>
    if( $s =~ /^RT(?:(0|[1-9]\d*)|M(IN|AX))$/ ) # no leading zeros, as for numbers
      {
      $s = defined $1 ? $RTMIN + $1 : $2 eq 'IN' ? $RTMIN : $RTMAX;
      die "Data::Tools::Process::Sigs: real-time signal unavailable or out of range [$n]\n" if $RTMIN < 1 or $s > $RTMAX;
      }
    $c = $SIGMAP{ $s } or die "Data::Tools::Process::Sigs: unknown or uncatchable signal [$n]\n";
    push @res, $c unless $seen{ $c }++;
    }
  return @res;
}

sub __sig_sum
{
  my $sum = 0;
  $sum += $_ for @_;
  return $sum;
}

##############################################################################

# installs the flag handler for the signals. returns the count of signals.
sub sig_flags_install
{
  my @sigs = __sig_names( @_ );
  $SIG{ $_ } = \&__sig_flag_handler for @sigs;
  return scalar @sigs;
}

# returns received counts of the signals and resets them. list context:
# one count per signal (after set expansion), scalar context: their sum.
sub sig_pending
{
  my @cnt = map { delete( $PENDING{ $_ } ) || 0 } __sig_names( @_ );
  return wantarray ? @cnt : __sig_sum( @cnt );
}

# as sig_pending() but does not reset the counts
sub sig_peek
{
  my @cnt = map { $PENDING{ $_ } || 0 } __sig_names( @_ );
  return wantarray ? @cnt : __sig_sum( @cnt );
}

# resets the counts of the signals, all signals without arguments
sub sig_reset
{
  if( @_ )
    {
    delete @PENDING{ __sig_names( @_ ) };
    }
  else
    {
    %PENDING = ();
    }
  return 1;
}

# resets all counts and clears the save stack, for forked processes
sub sig_reinit
{
  %PENDING = ();
  @STACK   = ();
  return 1;
}

##############################################################################

# sets the signals to IGNORE, returns the count of signals
sub sig_ignore
{
  my @sigs = __sig_names( @_ );
  $SIG{ $_ } = 'IGNORE' for @sigs;
  return scalar @sigs;
}

# sets the signals to DEFAULT, returns the count of signals
sub sig_default
{
  my @sigs = __sig_names( @_ );
  $SIG{ $_ } = 'DEFAULT' for @sigs;
  return scalar @sigs;
}

##############################################################################

# saves current %SIG values of the signals, returns frame id (stack level,
# 1 for the first frame) to be given to sig_pop()
sub sig_push
{
  my @sigs = __sig_names( @_ );
  die "Data::Tools::Process::Sigs: sig_push() without signals\n" unless @sigs;
  push @STACK, { 'PID' => $$, 'SIG' => [ map { [ $_, $SIG{ $_ } ] } @sigs ] };
  return scalar @STACK;
}

# restores frames from the top of the stack down to frame $id (from
# sig_push(), top frame if undef) and removes them. frames saved by
# another process (inherited by fork) are removed without restoring.
# returns the count of removed frames, undef for empty stack or bad $id.
sub sig_pop
{
  my $id = shift // scalar @STACK;

  return undef unless $id =~ /^\d+\z/ and $id >= 1 and $id <= @STACK; #cc20261212 \z, no trailing newline

  my $cnt = 0;
  while( @STACK >= $id )
    {
    my $f = pop @STACK;
    $cnt++;
    next if $f->{ 'PID' } != $$;
    for my $e ( @{ $f->{ 'SIG' } } )
      {
      my ( $s, $v ) = @$e;
      if( defined $v )
        {
        $SIG{ $s } = $v;
        }
      else
        {
        delete $SIG{ $s }; # was never set, back to default
        }
      }
    }

  return $cnt;
}

##############################################################################
1;


=pod

=head1 NAME

Data::Tools::Process::Sigs - signal flags and %SIG save/restore

=head1 SYNOPSIS

  use Data::Tools::Process::Sigs;

  # save the caller's handlers, install flag handlers
  my $frame = sig_push( 'SIGSET_DAEMON' );
  sig_reset();
  sig_flags_install( 'SIGSET_CTRL' );

  # main loop
  while( 1 )
    {
    last if sig_pending( 'INT', 'TERM' ); # sum of both, resets them
    reload_config() if sig_pending( 'HUP' );
    my ( $u1, $u2 ) = sig_pending( 'SIGSET_USR' );
    ...
    }

  # protect END blocks from stray signals, then exit
  sig_ignore( 'SIGSET_CTRL' );
  exit( 0 );

  # or give the caller's handlers back
  sig_pop( $frame );

  # forked process, start clean
  my $pid = fork();
  if( ! $pid )
    {
    sig_reinit();
    ...
    }

=head1 DESCRIPTION

Signal handlers installed by sig_flags_install() only increment a counter
for the received signal. The program checks the counters in its main loop
with sig_pending() (get the flags values and reset them) or sig_peek()
(just get values and leave flags as is), and runs the
actual handling code there. Handlers never run high-level code at random
places, never call object methods and hold no references, at the price of
a lag between the signal and its handling, up to the next check.

sig_push() and sig_pop() save and restore %SIG values without local(), so
the restore happens only where it is called, not when exit() or die()
unwinds the stack.

Signals and handlers are process-wide, so the counters and the save stack
are process globals, shared by all code in the process (all servers, pools,
etc.). A signal is counted once: the first sig_pending() for it takes the value
and resets the flag. Multiple flags can be read at once as separate values or
together as cumulative single one (f.e INT+TERM, see below).

All functions are exported by default.

=head1 SIGNAL NAMES AND SETS

Signals may be given as names with or without SIG prefix, in any case
('TERM', 'SIGTERM', 'term'), or as numbers (15). Aliases (CLD and CHLD,
etc.) are the same signal. KILL and STOP (and 0) cannot be caught or
ignored and are not accepted. Unknown names rise exception.

Signal numbers must be plain decimal numbers, exactly as perl lists them:
15 is accepted, 015, +15, 15.0 and 0xF are not and die as unknown.

Real-time signals may be given as RTMIN, RTMAX and RTE<lt>nE<gt> (with or without
SIG prefix, in any case: 'RT3', 'SIGRT3', 'rt3'). RTE<lt>nE<gt> is always RTMIN+n,
RT0 is RTMIN. The range is taken at run time from POSIX::SIGRTMIN() and
POSIX::SIGRTMAX() (the C library reserves the first real-time signals for
itself, glibc RTMIN is 34, not 32), perl build-time values are used if
these are missing. RTMIN and RTMAX use the same run-time range, so RT0 and
RTMIN are always the same signal. RTE<lt>nE<gt> above RTMAX, and any real-time
name without real-time signals, dies.
RTMIN+n and RTMAX-n forms (bash, systemd) are not accepted, use RTE<lt>nE<gt>.
Perl names the real-time signals between RTMIN and RTMAX NUM35, NUM36,
etc., the same signal given in any form (RT4, NUM38, 38) is the same
signal here.

Named sets start with SIGSET_ and expand to their signals in place:

  SIGSET_INT     INT TERM
  SIGSET_TERM    INT TERM (alias for SIGSET_INT)
  SIGSET_USR     USR1 USR2
  SIGSET_CTRL    INT TERM HUP USR1 USR2
  SIGSET_DAEMON  INT TERM HUP USR1 USR2 CHLD
  SIGSET_RT      RTMIN RTMAX RT1 RT2 .. (all real-time signals)
  SIGSET_DX      the signals of SIGSET_DAEMON and SIGSET_RT (daemon extended)

SIGSET_RT and SIGSET_DX are filled when the module is loaded, from the
run-time real-time range. Without real-time signals SIGSET_RT is empty and
SIGSET_DX is the same as SIGSET_DAEMON.

More sets can be added to %Data::Tools::Process::Sigs::SIGSET, the key
must start with SIGSET_, the value is an array reference of signal names
only. Nested sets are not allowed: a set name inside a set dies as unknown
signal. Sets are static data, the caller adding a set is responsible for
its correct content. Each signal is used once, duplicates are dropped and
the first position is kept.

Only upper case alphanumeric signal names (A-Z, 0-9) and set names (A-Z,
0-9 and _) are supported in %SIGSET keys and values. Names given to the
functions are upper-cased and trimmed, so any case and surrounding spaces
are accepted there.

=head1 FUNCTIONS

=head2 sig_flags_install( @signals )

Installs the flag handler for the signals. Returns the count of signals.

=head2 sig_pending( @signals )

Returns the received counts of the signals and resets them to 0. In list
context returns one count per signal, in the order given (after set
expansion), in scalar context returns their sum:

  if( sig_pending( 'INT', 'TERM' ) ) { ... }
  my ( $hup, $usr1 ) = sig_pending( 'HUP', 'USR1' );

Counts of standard signals are not exact numbers of sent signals: the
system merges a signal sent several times before it is delivered into one.
Real-time signals (RTMIN..RTMAX) are queued, not merged, so their counts
are exact, up to the system queue limit (RLIMIT_SIGPENDING).

=head2 sig_peek( @signals )

As sig_pending() but does not reset the counts.

=head2 sig_reset( @signals )

Resets the counts of the signals to 0, all counts without arguments.

=head2 sig_reinit()

Resets all counts and clears the save stack. Should be called by forked
processes right after fork(), unless they need the parent's pending signals
or saved frames.

=head2 sig_ignore( @signals ) / sig_default( @signals )

Sets the signals to IGNORE / DEFAULT. Return the count of signals.

=head2 $frame = sig_push( @signals )

Saves the current %SIG values of the signals on the save stack, returns the
frame id (the stack level, 1 for the first frame). Dies without signals.

Frame id can be used to restore exact frame (level) of signals if the stack
has more frames saved above. However sig_push() can be called without saving
frame id if right after will be called matching sig_pop(), see below.

=head2 sig_pop( $frame )

Restores the saved values of all frames from the top of the stack down to
$frame and removes them, so a missed sig_pop() of an inner frame does not
break the outer ones. Without $frame restores and removes only the top
frame. Values which were never set are deleted from %SIG (system default).

Frames saved by another process (inherited by fork()) are removed without
restoring anything.

Returns the count of removed frames, undef if the stack is empty or $frame
is not on it.

=head1 NOTES

=over 4

=item *

Only perl "safe" (deferred) signals, the default, are supported. Using this
module with unsafe signals (PERL_SIGNALS=unsafe) is not safe :) a handler
may run in the middle of a counter update.

=item *

Perl handlers, including the flag handler, do not protect END blocks: when
the program exits, signals with perl handlers are back to the system
default before END blocks run, so INT, TERM, HUP, etc. kill the process
while its END blocks run. Only IGNORE stays. Call sig_ignore() right before
exit() to protect END blocks (both on normal exit and after errors).

Do not set signals with local() in a frame outer to exit(): exit() unwinds
it and restores the old value before END blocks run. Use sig_push() and
sig_pop() instead.

Signals set to IGNORE stay ignored in programs started with exec(), for
example by system() inside END blocks.

=item *

Forked processes inherit the counters and the save stack, see sig_reinit().

=item *

A CHLD counter means only that some child processes changed state, it is
not the count of exited children (signals are merged), and nothing is
reaped: the code which owns the children must still call waitpid().
CHLD set to IGNORE makes children reaped automatically: system() and qx//
then return -1 and fork pools (Data::Tools::Process::ForkPool) lose their
processes.

=item *

Signals interrupt sleep(), select() and similar waits, so a main loop which
waits in them sees the counters soon after the signal.

With safe signals perl does not ask the system to restart interrupted
calls: low-level calls like sysread(), syswrite(), recv(), send() and
accept() return with an error and $! set to EINTR when a signal arrives,
and the caller must check for EINTR and retry them. Buffered PerlIO reads
(readline, <$fh>, read()) and wait() / waitpid() are retried by perl
after the handler runs and do not return on signals.

=back

=head1 SEE ALSO

L<Data::Tools::Process::ForkPool>, L<Data::Tools::Process::Forks>, L<perlipc>

=head1 AUTHOR

  Vladi Belperchinov-Shabanski "Cade"
        <cade@noxrun.com>
  http://cade.noxrun.com/

=head1 COPYRIGHT AND LICENSE

Copyright (c) 2026 Vladi Belperchinov-Shabanski "Cade"

This program is free software; you can redistribute it and/or modify it
under the terms of the GNU General Public License as published by the
Free Software Foundation; either version 2 of the License, or (at your
option) any later version.

=cut
