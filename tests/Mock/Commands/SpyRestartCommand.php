<?php

namespace Doppar\Queue\Tests\Mock\Commands;

use Doppar\Queue\Commands\QueueRestartCommand;

class SpyRestartCommand extends QueueRestartCommand
{
    use SpiesOnConsole;
}
