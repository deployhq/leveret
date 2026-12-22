require 'socket'

# A TCP server that accepts every connection and never says a word: a broker that stops answering after the TCP
# handshake, which is where a TLS client waits for the ServerHello it will never get.
module SilentServer
  # Yields the port, and a queue of the sockets the server accepted. Closes everything afterwards.
  def with_silent_server
    server = TCPServer.new('127.0.0.1', 0)
    accepted = Thread::Queue.new
    acceptor = Thread.new { loop { accepted << server.accept } }
    yield server.addr[1], accepted
  ensure
    acceptor&.kill
    server&.close
    accepted.pop.close until accepted.nil? || accepted.empty?
  end

  # Leveret connection options pointing at the silent server over TLS, so a connection start blocks in the TLS
  # handshake (OpenSSL::SSL::SSLSocket#connect) rather than in an AMQP read.
  def silent_tls_amqp(port)
    { host: '127.0.0.1', port: port, user: 'guest', pass: 'guest', tls: true, verify_peer: false,
      tls_silence_warnings: true, automatically_recover: false }
  end

  # True once the peer of +socket+ has closed it, within +timeout+ seconds.
  def closed_by_peer?(socket, timeout)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    loop do
      remaining = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
      return false if remaining <= 0
      next unless IO.select([socket], nil, nil, remaining)
      return true if socket.read_nonblock(4096, exception: false).nil? # the ClientHello comes first
    end
  rescue Errno::ECONNRESET
    true
  end
end
