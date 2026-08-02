{-# LANGUAGE ApplicativeDo
           , BangPatterns
           , DuplicateRecordFields
           , GeneralizedNewtypeDeriving
           , NoFieldSelectors
           , NumericUnderscores
           , OverloadedRecordDot
           , RecordWildCards #-}

module Main
  ( main
  ) where

import Control.Concurrent
import Control.Concurrent.STM.TVar
import Control.Monad
import Control.Monad.STM
import Data.Coerce
import Data.Foldable
import Data.IntMap.Lazy (IntMap)
import Data.IntMap.Lazy qualified as IntMap
import Data.List qualified as List
import Data.Pool.Introspection
import Data.Word
import GHC.Clock
import Numeric
import Options.Applicative
import System.Random
import Text.Read



data Approach = Sleep | Spin
                deriving stock Show



durationScale :: String -> Maybe Word64
durationScale unit =
  case unit of
    "s"  -> Just 1_000_000_000
    "ms" -> Just 1_000_000
    "us" -> Just 1_000
    "ns" -> Just 1
    _    -> Nothing



newtype Duration = -- | In nanoseconds.
                   Duration Word64
                   deriving stock (Eq, Ord)

instance Show Duration where
  showsPrec _ (Duration ns) =
    let (us, nr) = ns `quotRem` 1_000
        (ms, ur) = us `quotRem` 1_000
        ( s, mr) = ms `quotRem` 1_000

    in case () of
         () | nr == 0 && ur == 0 && mr == 0 -> shows  s . showString  "s"
            | nr == 0 && ur == 0            -> shows ms . showString "ms"
            | nr == 0                       -> shows us . showString "us"
            | otherwise                     -> shows ns . showString "ns"

unDuration :: Duration -> Word64
unDuration (Duration w) = w

_mkDuration :: Double -> Duration
_mkDuration = Duration . truncate . (* 1_000_000_000)

durationToSeconds :: Duration -> Double
durationToSeconds (Duration x) = fromIntegral x / 1_000_000_000



readDuration :: String -> Either String Duration
readDuration val = do
  let (num, unit) = List.break (\x -> x >= 'a' && x <= 'z') val

  case readEither num of
    Left _     -> Left $ showString "Duration is not an integer: " $ show num
    Right base
      | base <= 0 -> Left . showString "Duration is not an positive integer: " $ show num
      | otherwise ->
          case durationScale unit of
            Nothing    ->
              Left $ showString "Duration unit is not one of s/ms/us/ns: " $ show num

            Just scale -> Right $! Duration $ base * scale



data Range =
       Range
         { min :: !Duration
         , max :: !Duration
         }
       deriving stock Show

readRange :: String -> Either String Range
readRange val = do
  let (as, bs) = List.span (/= ':') val

  l <- readDuration as
  r <- readDuration $ drop 1 bs

  if l >= r
    then Left "Minimal duration is not smaller than the maximal one"
    else Right $ Range { min = l, max = r }

defaultRange :: Range
defaultRange = Range (Duration 10_000) (Duration 100_000)



plan :: RandomGen g => Items -> Range -> g -> ([Duration], g)
plan (Items n) (Range l r) g =
  coerce $
    uniformListR n (unDuration l, unDuration r) g



wait :: Approach -> Duration -> IO ()
wait Sleep = sleep
wait Spin  = spin

sleep :: Duration -> IO ()
sleep (Duration duration) = threadDelay . fromIntegral $ duration `quot` 1_000

spin :: Duration -> IO ()
spin (Duration duration) = do
  zero <- getMonotonicTimeNSec

  let !til = zero + duration

      go = do
        yield
        now <- getMonotonicTimeNSec
        unless (now >= til) go

  go



work :: Approach -> Pool () -> [Duration] -> IO ()
work approach pool durations = do
  for_ durations $ \duration ->
    withResource pool $ \_ ->
      wait approach duration



estimate :: [Duration] -> Double
estimate = foldl' (\acc duration -> acc + durationToSeconds duration) 0



splitGenList :: SplitGen g => Workers -> g -> ([g], g)
splitGenList = \(Workers n) -> go [] n
  where
    go !xs n g
      | n <= 0    = (xs, g)
      | otherwise = go (x:xs) (n - 1) g'
          where
            (x, g') = splitGen g



mkConfig :: Int -> PoolConfig ()
mkConfig stripes =
  setNumStripes (Just stripes) $
    defaultPoolConfig (pure ()) (\_ -> pure ()) 10.0 100



newtype WorkerId = WorkerId Int

data Result =
       Result
         { expected :: !Double
         , endTime  :: !Word64
         }

data Sync =
       Sync
         { ready   :: TVar Int
         , start   :: MVar ()
         , done    :: TVar Int
         , results :: TVar (IntMap Result)
         }

newSync :: IO Sync
newSync = do
  ready   <- newTVarIO 0
  start   <- newEmptyMVar
  done    <- newTVarIO 0
  results <- newTVarIO IntMap.empty

  pure Sync {..}

waitForStart :: Sync -> IO ()
waitForStart sync = do
  atomically $ modifyTVar' sync.ready (+1)
  readMVar sync.start

startWhenAligned :: Workers -> Sync -> IO Word64
startWhenAligned (Workers n) sync = do
  atomically $ do
    val <- readTVar sync.ready
    when (val < n) $
      retry

  startTime <- getMonotonicTimeNSec

  putMVar sync.start ()

  pure startTime

markDone :: WorkerId -> Sync -> Result -> IO ()
markDone (WorkerId i) sync res = do
  atomically $ modifyTVar' sync.results $ IntMap.insert i res
  atomically $ modifyTVar' sync.done (+1)

waitForCompletion :: Workers -> Sync -> IO (IntMap Result)
waitForCompletion (Workers n) sync = do
  atomically $ do
    val <- readTVar sync.done
    when (val < n) $
      retry

  atomically $ readTVar sync.results



worker
  :: RandomGen g
  => Approach -> Items -> Range -> Sync -> WorkerId -> Pool () -> g -> IO ()
worker approach items range sync workerId pool g = do
  _ <- forkIO $ do
         let (durations, _) = plan items range g

             !expected = estimate durations

         waitForStart sync

         work approach pool durations

         endTime <- getMonotonicTimeNSec

         let !result =
                Result
                  { expected = expected
                  , endTime  = endTime
                  }

         markDone workerId sync result

  pure ()



data Outputs =
       Outputs
         { startTime :: !Word64
         , results   :: !(IntMap Result)
         }

orchestrate :: Args -> IO Outputs
orchestrate args = do
  let (gens, _) = splitGenList args.workers $ mkStdGen 0

  pool <- newPool $ mkConfig args.stripes

  sync <- newSync

  for_ (zip [0..] gens) $ \(n, gen) ->
    worker args.approach args.items args.itemSize sync (WorkerId n) pool gen

  startTime <- startWhenAligned args.workers sync

  putStrLn "Started"

  results <- waitForCompletion args.workers sync

  putStrLn "Completed"
  putStrLn ""

  pure $! Outputs {..}




newtype Workers = Workers Int
                  deriving newtype (Show, Read)

newtype Items = Items Int
                deriving newtype (Show, Read)

data Args =
       Args
         { approach :: !Approach
         , workers  :: !Workers
         , items    :: !Items
         , itemSize :: !Range
         , stripes  :: !Int
         }
       deriving stock Show

argParser :: Parser Args
argParser = do
  approach <- flag Spin Sleep $
                long "sleep" <> help "Workers sleep instead of busy-waiting"

  workers  <- option auto $
                   long "workers" <> value (Workers 4) <> metavar "NUM"
                <> help "Number of workers (default 4)"

  items    <- option auto $
                   long "items" <> value (Items 1000) <> metavar "NUM"
                <> help "Number of items to process for each worker (default 1000)"

  itemSize <- option (eitherReader readRange) $
                   long "item-size" <> value defaultRange <> metavar "MIN:MAX"
                <> help "Size of each item (default 10us:100us)"

  stripes  <- option auto $
                   long "stripes" <> value 1 <> metavar "NUM"
                <> help "Number of stripes in the pool (default 1)"

  pure Args {..}

argInfo :: ParserInfo Args
argInfo = info (argParser <**> helper) fullDesc



main :: IO ()
main = do
  args <- execParser argInfo
  bench args

bench :: Args -> IO ()
bench args = do
  announce args

  outputs <- orchestrate args

  analyze args.workers $ rebalance args.items outputs



announce :: Args -> IO ()
announce args = do
  caps <- getNumCapabilities

  putStrLn "Arguments: "

  putStrLn . showString "  " . shows args.workers . showString " workers over "
                                                  $ shows caps " capabilities"

  putStrLn . showString "  " . shows args.items . showString " items, each between "
                             . shows args.itemSize.min . showString " and "
                             $ show args.itemSize.max

  putStrLn . showString "  " $ shows args.stripes " stripes"

  case args.approach of
    Sleep -> putStrLn $ "  Workers sleep instead of busy-waiting"
    Spin  -> pure ()

  putStrLn ""



data Measurement =
       Measurement
         { expectedPerItem :: !Double
         , overheadPerItem :: !Double
         }

rebalance :: Items -> Outputs -> [Measurement]
rebalance (Items items) outputs = foldl' f [] $ IntMap.elems outputs.results
  where
    f :: [Measurement] -> Result -> [Measurement]
    f xs result =
      let actual = (/ 1_000_000_000) . fromIntegral $ result.endTime - outputs.startTime

          !x = Measurement
                 { expectedPerItem = result.expected / fromIntegral items
                 , overheadPerItem = (actual - result.expected) / fromIntegral items
                 }

      in x : xs



mean :: Int -> [Double] -> Double
mean n xs = sum xs / fromIntegral n

variance :: Int -> [Double] -> Double
variance n xs =
  let avg = mean n xs

  in sum (fmap ((\x -> x * x) . subtract avg) xs) / fromIntegral n

stdDev :: Int -> [Double] -> Double
stdDev n xs = sqrt (variance n xs)



showsTimeNicely :: Double -> ShowS
showsTimeNicely time =
  let showScaled scale unit = showFFloat (Just 2) (time * scale) . showString unit

  in case () of
       () | time >= 0.1         -> showScaled 1             "s"
          | time >= 0.000_1     -> showScaled 1_000         "ms"
          | time >= 0.000_000_1 -> showScaled 1_000_000     "us"
          | otherwise           -> showScaled 1_000_000_000 "ns"



analyze :: Workers -> [Measurement] -> IO ()
analyze (Workers n) ms = do
  let expectedN = fmap (.expectedPerItem) ms

      overheadN = fmap (.overheadPerItem) ms

  putStrLn "Results: "

  putStrLn . showString "  Expected time per item: "
           . showsTimeNicely (mean n expectedN)
           . showString " ± " $ showsTimeNicely (2 * stdDev n expectedN) []

  putStrLn . showString "  Extra time spent per item: "
           . showsTimeNicely (mean n overheadN)
           . showString " ± " $ showsTimeNicely (2 * stdDev n overheadN) []

  putStrLn ""
