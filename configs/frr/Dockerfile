FROM quay.io/frrouting/frr:10.5.0

# Install iptables for NAT functionality (Alpine-based image)
USER root
RUN apk add --no-cache iptables iproute2

# Copy FRR configuration files
COPY daemons.conf /etc/frr/daemons
COPY frr.conf /etc/frr/frr.conf
COPY nat-setup.sh /nat-setup.sh

RUN chmod +x /nat-setup.sh

ENTRYPOINT ["/nat-setup.sh"]
CMD ["/usr/lib/frr/docker-start"]
