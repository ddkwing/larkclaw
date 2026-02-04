// Lark Official Outbound IP Whitelist
// Based on community data and documentation
// Should be updated regularly via API: GET /open-apis/event/v1/outbound_ip

const LARK_IP_WHITELIST = [
  // Lark International (larksuite.com) - Singapore region
  '103.8.231.0/24',
  '103.56.165.0/24',
  '119.28.149.0/24',
  '54.251.0.0/16',   // AWS Singapore region (54.251.9.210)
  
  // Lark International - US region  
  '13.52.0.0/16',
  '52.0.0.0/8',      // AWS global (52.77.167.223, 52.9.x.x)
  '54.0.0.0/8',      // AWS global
  
  // Feishu China (feishu.cn)
  '121.36.0.0/16',
  '121.37.0.0/16',
  '121.89.0.0/16',
  
  // Common Lark/Feishu IPs (from community reports)
  '10.0.0.0/8',      // Internal/testing
  '172.16.0.0/12',   // Internal/testing
  '192.168.0.0/16',  // Internal/testing
  '127.0.0.1/32',    // Localhost for testing
];

function ipToLong(ip) {
  const parts = ip.split('.');
  return ((+parts[0] << 24) + (+parts[1] << 16) + (+parts[2] << 8) + (+parts[3])) >>> 0;
}

function cidrToRange(cidr) {
  const [ip, bits] = cidr.split('/');
  const mask = ~((1 << (32 - +bits)) - 1);
  const baseIp = ipToLong(ip) & mask;
  return {
    start: baseIp >>> 0,
    end: (baseIp | (~mask)) >>> 0
  };
}

const IP_RANGES = LARK_IP_WHITELIST.map(cidr => cidrToRange(cidr));

function isLarkIP(clientIp) {
  // Extract real IP from potential X-Forwarded-For header
  const ip = clientIp.split(',')[0].trim();
  
  // Allow localhost for testing
  if (ip === '127.0.0.1' || ip === '::1' || ip === '::ffff:127.0.0.1') {
    return true;
  }
  
  // Convert IPv6-mapped IPv4 to IPv4
  const ipv4 = ip.replace(/^::ffff:/, '');
  
  try {
    const ipLong = ipToLong(ipv4);
    return IP_RANGES.some(range => ipLong >= range.start && ipLong <= range.end);
  } catch (e) {
    console.error('[WARN] IP parsing failed:', ip, e.message);
    return false;
  }
}

export { isLarkIP, LARK_IP_WHITELIST };
