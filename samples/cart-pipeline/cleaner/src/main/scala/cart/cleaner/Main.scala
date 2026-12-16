package cart.cleaner

// docs:start main
import ankka.flow.pekko.PekkoStreamlets

object Main:
  def main(args: Array[String]): Unit = PekkoStreamlets.run(Cleaner, args)
// docs:end main
