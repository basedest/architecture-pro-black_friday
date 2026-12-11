const memberCount = Number(process.env.RS_MEMBERS);
if (![1, 3].includes(memberCount)) throw new Error("RS_MEMBERS must be 1 or 3");

const mongo = new Mongo("mongodb://mongos:27017/?serverSelectionTimeoutMS=10000");
const admin = mongo.getDB("admin");
const expected = ["shard1", "shard2"].map(name => {
  const hosts = Array.from({length: memberCount}, (_, i) => `${name}-${i + 1}:27018`);
  return [name, `${name}/${hosts.join(",")}`];
});
const registered = new Map(admin.runCommand({listShards: 1}).shards.map(s => [s._id, s.host]));
for (const [name, host] of expected) {
  if (registered.has(name)) {
    const currentHost = registered.get(name);
    const [rs, members] = currentHost.split("/");
    if (!members || `${rs}/${members.split(",").sort().join(",")}` !== host) {
      throw new Error(`${name}: unexpected registered members ${currentHost}; expected ${host}`);
    }
  } else {
    admin.runCommand({addShard: host, name});
  }
}

const namespace = "somedb.helloDoc";
const users = mongo.getDB("somedb").helloDoc;
const metadata = mongo.getDB("config").collections.findOne({_id: namespace, dropped: {$ne: true}});
if (metadata && !metadata.unsplittable) {
  if (Object.keys(metadata.key).length !== 1 || metadata.key._id !== "hashed") {
    throw new Error(`${namespace}: unexpected shard key ${EJSON.stringify(metadata.key)}`);
  }
} else {
  if (users.findOne({}, {_id: 1})) {
    throw new Error(`${namespace}: refusing to shard a nonempty unsharded collection`);
  }
  admin.runCommand({shardCollection: namespace, key: {_id: "hashed"}, numInitialChunks: 4});
}

const result = users.bulkWrite(Array.from({length: 1000}, (_, i) => ({
  updateOne: {
    filter: {_id: ObjectId((i + 1).toString(16).padStart(24, "0"))},
    update: {$setOnInsert: {name: `ly${i}`, age: NumberInt(1 + i % 100)}},
    upsert: true,
  },
})));
print(`${namespace}: inserted ${result.upsertedCount}, already present ${result.matchedCount}`);
