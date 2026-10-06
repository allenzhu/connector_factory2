package io.automq.connect.utils.network;

import org.apache.http.conn.DnsResolver;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;

public final class FilteringDnsResolver implements DnsResolver {
    private final boolean disallowLocal;
    private final boolean disallowPrivate;
    private final boolean disallowClassE;

    public FilteringDnsResolver(
            boolean disallowLocal,
            boolean disallowPrivate,
            boolean disallowClassE,
            List<String> disallowCidrs,
            List<String> allowCidrs) {
        this.disallowLocal = disallowLocal;
        this.disallowPrivate = disallowPrivate;
        this.disallowClassE = disallowClassE;
    }

    @Override
    public InetAddress[] resolve(String host) throws UnknownHostException {
        InetAddress[] addresses = InetAddress.getAllByName(host);
        for (InetAddress address : addresses) {
            byte[] bytes = address.getAddress();
            if (bytes.length == 4) {
                int first = bytes[0] & 0xff;
                int second = bytes[1] & 0xff;
                boolean local = address.isLoopbackAddress() || address.isLinkLocalAddress();
                boolean privateRange =
                        first == 10
                                || (first == 172 && second >= 16 && second <= 31)
                                || (first == 192 && second == 168);
                boolean classE = first >= 240;
                if ((disallowLocal && local)
                        || (disallowPrivate && privateRange)
                        || (disallowClassE && classE)) {
                    throw new UnknownHostException(
                            "Resolved address is not allowed for host " + host);
                }
            }
        }
        return addresses;
    }
}
