namespace Mysoft.WebSockets
{
    public sealed class RedisChannels
    {
        private readonly string _prefix;
        public RedisChannels(string prefix)
        {
            _prefix = prefix;
        }

        public string All => _prefix + ":all";

        public string Connection(string connectionId)
        {
            return _prefix + ":connection:" + connectionId;
        }

        public string Group(string groupName)
        {
            return _prefix + ":group:" + groupName;
        }

        public string User(string userId)
        {
            return _prefix + ":user:" + userId;
        }
    }
}