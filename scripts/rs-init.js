const memberCount = Number(process.env.RS_MEMBERS);
if (![1, 3].includes(memberCount)) throw new Error("RS_MEMBERS must be 1 or 3");

function waitFor(deadline, description, probe) {
  let lastError;
  while (Date.now() < deadline) {
    try {
      const result = probe();
      if (result) return result;
    } catch (error) {
      if (!error.name.startsWith("MongoNetwork") && error.name !== "MongoServerSelectionError") {
        throw error;
      }
      lastError = error;
    }
    sleep(500);
  }
  throw new Error(`120s timeout waiting for ${description}${lastError ? `: ${lastError.message}` : ""}`);
}

function initReplicaSet(name, port, configServer) {
  const deadline = Date.now() + 120_000;
  const hosts = Array.from({length: memberCount}, (_, i) => `${name}-${i + 1}:${port}`);
  const nodes = hosts.map(host => waitFor(deadline, `${host} ping`, () => {
    const admin = new Mongo(`mongodb://${host}/?directConnection=true&readPreference=primaryPreferred&serverSelectionTimeoutMS=1000&connectTimeoutMS=1000&socketTimeoutMS=2000`).getDB("admin");
    admin.runCommand({ping: 1});
    return admin;
  }));
  const first = nodes[0];
  let config;
  try {
    config = first.runCommand({replSetGetConfig: 1}).config;
  } catch (error) {
    if (error.codeName !== "NotYetInitialized") throw error;
    first.runCommand({replSetInitiate: {
      _id: name,
      ...(configServer ? {configsvr: true} : {}),
      members: hosts.map((host, _id) => ({_id, host})),
    }});
    config = first.runCommand({replSetGetConfig: 1}).config;
  }
  if (config._id !== name || Boolean(config.configsvr) !== configServer ||
      config.members.map(member => member.host).sort().join(",") !== hosts.join(",")) {
    throw new Error(`unexpected replica set config: ${EJSON.stringify(config)}`);
  }

  const members = waitFor(deadline, "one PRIMARY and all other members SECONDARY", () => {
    const {members} = first.runCommand({replSetGetStatus: 1});
    return members.filter(m => m.health === 1 && m.stateStr === "PRIMARY").length === 1 &&
      members.filter(m => m.health === 1 && m.stateStr === "SECONDARY").length === memberCount - 1 && members;
  });
  print(`${name}: ${members.map(m => `${m.name} ${m.stateStr}`).join(", ")}`);
}

for (const [name, port, configServer] of [["cfg", 27019, true], ["shard1", 27018, false], ["shard2", 27018, false]]) {
  try {
    initReplicaSet(name, port, configServer);
  } catch (error) {
    throw new Error(`${name}: ${error.message}`);
  }
}
