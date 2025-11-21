const MongoClient = require('mongodb').MongoClient;

module.exports = MongoShardedCluster = function(options = {}) {
  // 30 secs
  this._lookupInterval = options.lookupInterval || 1000 * 30;
  
  this._shardMap = {};
  this._stopped = false;
  this._started = false;
  this._lookupDbSize = this._lookupDbSize.bind(this);
};

MongoShardedCluster.prototype.addShard = function(name, conn, client) {
  if(this._shardMap[name]) {
    throw new Error("Shard exists: " + name);
  }

  this._shardMap[name] = {
    conn: conn,
    size: null,
    name: name, 
    client: client
  };
};

MongoShardedCluster.prototype.getConnection = function(name) {
  const shardInfo = this._shardMap[name];

  if(!shardInfo) {
    throw new Error("Shard does not exists: " + name);
  }

  return shardInfo.conn;
};

MongoShardedCluster.prototype.getShardNames = function () {
  return Object.keys(this._shardMap);
};

MongoShardedCluster.prototype.pickShard = function() {
  if(!this._started || this._stopped) {
    throw new Error("Dbsize lookup is not running yet!");
  }

  let lowestSizedShard = null;

  Object.values(this._shardMap).forEach(shardInfo => {
    if (!lowestSizedShard) {
      lowestSizedShard = shardInfo;
      return;
    }

    if (lowestSizedShard.size > shardInfo.size) {
      lowestSizedShard = shardInfo;
    }
  });

  return lowestSizedShard.name;
};

MongoShardedCluster.prototype.startDbSizeLookup = function(callback = () => {}) {
  let self = this;
  let callbackCalled = false;

  if(self._started) {
    throw new Error("Already started");
  }
  self._started = true;

  async function startLookup() {
    if(self._stopped) {
      return;
    }

    const shardInfoList = Object.values(self._shardMap);
    const startTime = Date.now();

    try {
      await Promise.all(shardInfoList.map(info => {
        return self._lookupDbSize(info)
      }));
    } catch (err) {
      // We don't forward the error to the callback, since it has no meaning
      // or use
      console.warn("WARN - failed dbsize lookup:", err);
    }

    const timeTaken = Date.now() - startTime;
    const intervalTime = Math.max(0, self._lookupInterval - timeTaken);

    // Only run the callback the first time
    if (!callbackCalled) {
      callbackCalled = true;
      callback();
    }

    setTimeout(startLookup, intervalTime);
  }

  startLookup();
};

MongoShardedCluster.prototype._lookupDbSize = async function(shardInfo) {
  let stat = await shardInfo.conn.command({dbStats: 1, scale: 1});

  shardInfo.size = stat.dataSize + stat.indexSize;
};

MongoShardedCluster.prototype.stop = function() {
  this._stopped = true;
};

MongoShardedCluster.initFromEnv = function(connectOptions = {}) {
  const mongoCluster = new MongoShardedCluster();
  const envKeys = Object.keys(process.env);

  const regExp = /^MONGO_SHARD_URL_(.*)/;
  
  envKeys
    .filter(key => key.match(regExp))
    .forEach(key => {
      let shardName = key.match(regExp)[1];
      let url = process.env[key];

      const client = new MongoClient(url, connectOptions);
      const db = client.db();

      mongoCluster.addShard(shardName, db, client);
    });
  
  const shards = Object.keys(mongoCluster._shardMap).join(", ");
  console.log("Initialized Mongo Sharded Cluster for shards:", shards);

  return mongoCluster;
};
