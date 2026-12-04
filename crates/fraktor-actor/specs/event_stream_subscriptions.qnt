// Pekko v2.0.0: event/EventBus.scala (SubchannelClassification),
// util/SubclassifiedIndex.scala (addKey and addValue), and event/Logging.scala (LoggingBus).
// Fraktor declares subclass links explicitly and can restart an existing logger.
module event_stream_subscriptions {
  type Channel = Parent | Child | Leaf
  type Link = ChildToParent | LeafToChild
  type Recipient = First | Second | Logger
  type Level = Error | Warning | Info | Debug
  type LoggerLevel = Unset | At({ level: Level })
  type Action = Init | Subscribe({ who: Recipient, channel: Channel }) | Declare({ link: Link })
    | Publish({ channel: Channel }) | StartLoggers({ level: Level }) | PublishLog({ level: Level })

  type SubscriptionTable = {
    links: Set[(Channel, Channel)],
    channels: Channel -> Set[Recipient],
    logChannels: Set[Level],
  }
  type Observation = { logLevel: LoggerLevel, delivered: List[Recipient] }

  var table: SubscriptionTable
  var observed: Observation
  var lastAction: Action

  pure val channels = Set(Parent, Child, Leaf)
  pure val links = Set(ChildToParent, LeafToChild)
  pure val subscribers = Set(First, Second)
  pure val levels = Set(Error, Warning, Info, Debug)

  pure def endpoints(link: Link): (Channel, Channel) = match link {
    | ChildToParent => (Child, Parent)
    | LeafToChild => (Leaf, Child)
  }

  pure def inSubtree(edges: Set[(Channel, Channel)], channel: Channel, root: Channel): bool =
    channel == root or edges.contains((channel, root))
      or edges.exists(edge => edge._1 == channel and edges.contains((edge._2, root)))

  // Declaring a link materializes its endpoints. Any new channel is still unlinked.
  pure def ensure(known: Channel -> Set[Recipient], channel: Channel): Channel -> Set[Recipient] =
    if (known.keys().contains(channel)) known else known.put(channel, Set())

  pure def addRecipients(known: Channel -> Set[Recipient], edges: Set[(Channel, Channel)],
                         root: Channel, recipients: Set[Recipient]): Channel -> Set[Recipient] =
    known.keys().mapBy(channel =>
      if (inSubtree(edges, channel, root)) known.get(channel).union(recipients) else known.get(channel))

  pure def afterDeclare(t: SubscriptionTable, link: Link): SubscriptionTable = {
    val edge = endpoints(link)
    val withParent = ensure(t.channels, edge._2)
    val inherited = withParent.get(edge._2)
    val known = if (withParent.keys().contains(edge._1)) withParent else withParent.put(edge._1, inherited)
    val edges = t.links.union(Set(edge))
    { ...t, links: edges, channels: addRecipients(known, edges, edge._1, inherited) }
  }

  pure def severity(level: Level): int = match level {
    | Error => 1
    | Warning => 2
    | Info => 3
    | Debug => 4
  }

  pure def acceptedLevels(level: Level): Set[Level] =
    levels.filter(candidate => severity(candidate) <= severity(level))

  pure def afterStart(t: SubscriptionTable, level: Level): SubscriptionTable =
    { ...t, logChannels: acceptedLevels(level) }

  action update(subscriptions: SubscriptionTable, observation: Observation, label: Action): bool = all {
    table' = subscriptions,
    observed' = observation,
    lastAction' = label,
  }

  action init = update({ links: Set(), channels: Map(), logChannels: Set() },
    { logLevel: Unset, delivered: List() }, Init)

  action subscribe(who: Recipient, channel: Channel): bool =
    update({ ...table, channels: addRecipients(ensure(table.channels, channel), table.links, channel, Set(who)) },
      { ...observed, delivered: List() }, Subscribe({ who: who, channel: channel }))

  action declare(link: Link): bool =
    update(afterDeclare(table, link), { ...observed, delivered: List() }, Declare({ link: link }))

  action publish(channel: Channel): bool = {
    val known = ensure(table.channels, channel)
    val delivered = List(First, Second).select(who => known.get(channel).contains(who))
    update({ ...table, channels: known }, { ...observed, delivered: delivered }, Publish({ channel: channel }))
  }

  action startLoggers(level: Level): bool =
    update(afterStart(table, level), { logLevel: At({ level: level }), delivered: List() },
      StartLoggers({ level: level }))

  action publishLog(level: Level): bool = {
    val delivered = if (table.logChannels.contains(level)) List(Logger) else List()
    update(table, { ...observed, delivered: delivered }, PublishLog({ level: level }))
  }

  action step = any {
    { nondet who = subscribers.oneOf() nondet channel = channels.oneOf() subscribe(who, channel) },
    { nondet link = links.oneOf() declare(link) },
    { nondet channel = channels.oneOf() publish(channel) },
    { nondet level = levels.oneOf() startLoggers(level) },
    { nondet level = levels.oneOf() publishLog(level) },
  }

  val inheritedSubscriptionsReachChildren = table.links.forall(edge =>
    table.channels.get(edge._2).subseteq(table.channels.get(edge._1)))
  val loggerHasExactSubscriptions = table.logChannels == (match observed.logLevel {
    | Unset => Set()
    | At(setting) => acceptedLevels(setting.level)
  })
  val invariant = inheritedSubscriptionsReachChildren and loggerHasExactSubscriptions

  val subscribed = match lastAction { | Subscribe(_) => true | _ => false }
  val declared = match lastAction { | Declare(_) => true | _ => false }
  val published = match lastAction { | Publish(_) => true | _ => false }
  val startedLoggers = match lastAction { | StartLoggers(_) => true | _ => false }
  val publishedLog = match lastAction { | PublishLog(_) => true | _ => false }

  run lateHierarchyTest =
    init
      .then(subscribe(First, Parent))
      .then(publish(Child))
      .expect(observed.delivered == List())
      .then(subscribe(Second, Child))
      .then(declare(LeafToChild))
      .then(publish(Leaf))
      .expect(observed.delivered == List(Second))
      .then(declare(ChildToParent))
      .then(publish(Child))
      .expect(observed.delivered == List(First, Second))
      .then(publish(Leaf))
      .expect(observed.delivered == List(First, Second))

  run lowerLoggerRestartTest =
    init
      .then(startLoggers(Debug))
      .then(publishLog(Debug))
      .expect(observed.delivered == List(Logger))
      .then(startLoggers(Error))
      .then(publishLog(Debug))
      .expect(observed.delivered == List())
      .then(publishLog(Info))
      .expect(observed.delivered == List())
      .then(publishLog(Warning))
      .expect(observed.delivered == List())
      .then(publishLog(Error))
      .expect(observed.delivered == List(Logger))
}
