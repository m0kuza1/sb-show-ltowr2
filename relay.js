// Funkverbindung Handy <-> Fernseher ueber zwei oeffentliche MQTT-Server (nur Steuerwoerter, keine Inhalte)
window.Relay = (function(){
  const T = "sbshow/ptksloo4nd1e";
  const URLS = ["wss://broker.hivemq.com:8884/mqtt", "wss://test.mosquitto.org:8081/mqtt"];
  const seen = [], subs = {}, listeners = [];
  let onState = ()=>{};
  const clients = URLS.map(u=>{
    const c = mqtt.connect(u, {clientId: "sba" + Math.random().toString(16).slice(2, 10), reconnectPeriod: 2000, connectTimeout: 8000, clean: true, keepalive: 20});
    c.on("connect", ()=>{ Object.keys(subs).forEach(t=>c.subscribe(T + "/" + t)); onState(); });
    c.on("close", ()=>onState()); c.on("offline", ()=>onState()); c.on("error", ()=>{});
    c.on("message", (topic, payload)=>{
      let m; try{ m = JSON.parse(payload.toString()); }catch(e){ return; }
      if(m.id){ if(seen.includes(m.id)) return; seen.push(m.id); if(seen.length > 200) seen.shift(); }
      const t = topic.slice(T.length + 1); (subs[t] || []).forEach(f=>f(m.m));
    });
    return c;
  });
  return {
    on(t, f){ (subs[t] = subs[t] || []).push(f); clients.forEach(c=>c.connected && c.subscribe(T + "/" + t)); },
    send(t, m, retain){ const p = JSON.stringify({id: Date.now().toString(36) + Math.random().toString(36).slice(2, 7), m}); clients.forEach(c=>c.connected && c.publish(T + "/" + t, p, {qos: 0, retain: !!retain})); },
    connected(){ return clients.filter(c=>c.connected).length; },
    onState(f){ onState = f; }
  };
})();
